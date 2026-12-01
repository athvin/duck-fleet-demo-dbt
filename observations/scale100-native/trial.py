"""Run the demo's dbt data checks using a disposable native DuckLake catalog."""
import argparse
from collections import Counter
from contextlib import closing
import importlib.metadata
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

import duckdb
import psutil


def check_build(target, phase):
    result = json.loads((target / 'run_results.json').read_text())
    manifest = json.loads((target / 'manifest.json').read_text())
    nodes = {**manifest['nodes'], **manifest['unit_tests']}
    expected = {
        key for key, node in nodes.items()
        if node['package_name'] == 'duckfleet_demo'
        and node['resource_type'] in {'model', 'seed', 'snapshot', 'unit_test', 'test'}
        and node['config'].get('materialized') != 'ephemeral'
    }
    if phase == 'incremental':
        fact = 'model.duckfleet_demo.fact_events'
        expected = {key for key in expected if key == fact or
                    (nodes[key]['resource_type'] == 'test' and fact in nodes[key]['depends_on']['nodes'])}
    elif phase in {'changed', 'repeated'}:
        expected = {'model.duckfleet_demo.stg_customer_regions', 'snapshot.duckfleet_demo.customer_regions',
                    'model.duckfleet_demo.customer_region_history'}
    statuses = {row['unique_id']: row['status'] for row in result['results']}
    assert expected == set(statuses), (expected - set(statuses), set(statuses) - expected)
    assert len(statuses) == len(result['results'])
    for key, status in statuses.items():
        want = 'pass' if nodes[key]['resource_type'] in {'test', 'unit_test'} else 'success'
        assert status == want, (key, status, want)
    return {'invocation': result['metadata']['invocation_id'], 'elapsed_seconds': result['elapsed_time'],
            'nodes': statuses, 'status_counts': dict(Counter(statuses.values()))}


def check_data(db, scale, fact_count):
    expected = {
        'customers': 200, 'stg_customers': 200, 'stg_customer_regions': 200,
        'customer_regions': 200, 'customer_region_history': 200, 'raw_events': 30_000_000 * scale,
        'customer_journeys': 200, 'daily_revenue': 1320, 'customer_ltv': 200, 'top_customers': 10,
        'fact_events': fact_count, 'shop_customers': 2000 * scale, 'shop_products': 500 * scale,
        'shop_orders': 100_000 * scale, 'shop_order_lines': 400_000 * scale,
        'order_line_facts': 400_000 * scale, 'customer_order_metrics': 2000 * scale,
        'shop_customer_activity': 2000 * scale,
    }
    counts = {table: db.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0] for table in expected}
    counts['first_id'], counts['last_id'] = db.execute('SELECT min(event_id), max(event_id) FROM fact_events').fetchone()
    counts['journey_events'] = db.execute('SELECT sum(events) FROM customer_journeys').fetchone()[0]
    counts['invalid_customers'] = db.execute(
        'SELECT count(*) FROM shop_customer_activity WHERE orders <> 50 '
        'OR latest_order_sequence <> orders OR distinct_products < 1'
    ).fetchone()[0]
    expected.update(first_id=0, last_id=fact_count-1, journey_events=30_000_000, invalid_customers=0)
    assert counts == expected, {k: (counts[k], v) for k, v in expected.items() if counts[k] != v}
    return counts


def measure_files(db, data):
    tables = db.execute("SELECT table_name FROM information_schema.tables WHERE table_catalog='lake' "
                        "AND table_schema='scale_trial' AND table_type='BASE TABLE'").fetchall()
    objects = {}
    for (table,) in tables:
        for name, size, deletion, deletion_size in db.execute(
            "SELECT data_file, data_file_size_bytes, delete_file, delete_file_size_bytes "
            "FROM ducklake_list_files('lake', ?, schema=>'scale_trial')", [table]
        ).fetchall():
            for key, nbytes in ((name, size), (deletion, deletion_size)):
                if key is None:
                    continue
                path = Path(key).resolve()
                assert path.is_relative_to(data) and path.stat().st_size == nbytes, key
                assert key not in objects or objects[key] == nbytes
                objects[key] = nbytes
    assert objects
    return {'objects': len(objects), 'bytes': sum(objects.values())}


def check_snapshot(db):
    result = db.execute("""
        WITH history AS (SELECT * FROM customer_region_history),
        expected(id, old_region, new_region) AS (VALUES (1,'south','north'),(2,'east','west'),(3,'west','east'))
        SELECT (SELECT count(*) FROM history) AS versions,
          (SELECT count(DISTINCT customer_id) FROM history WHERE valid_to IS NULL) AS current_customers,
          (SELECT count(*) FROM history h JOIN expected e ON h.customer_id=e.id AND h.region=e.old_region
           WHERE h.valid_from=timestamp '2026-01-01' AND h.valid_to=timestamp '2026-02-01'
             AND timestamp '2026-01-31 23:59:59'>=h.valid_from AND timestamp '2026-01-31 23:59:59'<h.valid_to) AS before_change,
          (SELECT count(*) FROM history h JOIN expected e ON h.customer_id=e.id AND h.region=e.new_region
           WHERE h.valid_from=timestamp '2026-02-01' AND h.valid_to IS NULL) AS at_change,
          (SELECT count(*) FROM history WHERE customer_id>3 AND valid_to IS NULL AND valid_from=timestamp '2026-01-01') AS unchanged
    """)
    values = dict(zip([c[0] for c in result.description], result.fetchone()))
    assert values == dict(versions=203, current_customers=200, before_change=3, at_change=3, unchanged=197), values
    return values


def measure_build(command, spill_directory):
    peak_rss = peak_spill = 0
    with subprocess.Popen(command) as proc:
        parent = psutil.Process(proc.pid)
        while proc.poll() is None:
            # Windows' dbt launcher starts a Python child. Include the whole client process tree.
            try:
                processes = [parent, *parent.children(recursive=True)]
            except psutil.NoSuchProcess:
                processes = []
            working_set = 0
            for process in processes:
                try:
                    working_set += process.memory_info().rss
                except psutil.NoSuchProcess:
                    pass
            peak_rss = max(peak_rss, working_set)
            spill = 0
            for path in spill_directory.glob('*'):
                try:
                    spill += path.stat().st_size
                except FileNotFoundError:
                    pass
            peak_spill = max(peak_spill, spill)
            time.sleep(0.5)
        stats = {'sample_interval_seconds': 0.5, 'peak_client_tree_rss_bytes': peak_rss,
                 'peak_spill_file_bytes': peak_spill}
        print('Client and spill observations', stats, flush=True)
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, command)
        return stats


def run_trial(scale, root, output, memory, spill):
    data = root / 'data'
    catalog = f'ducklake:{(root / "catalog.ducklake").as_posix()}'
    settings = {'threads': 2, 'memory_limit': memory, 'max_temp_directory_size': spill, 'preserve_insertion_order': False}
    profile = {'type': 'duckdb', 'path': (root/'driver.db').as_posix(), 'database': 'lake', 'schema': 'scale_trial',
               'threads': 1, 'extensions': ['ducklake'],
               'attach': [{'path': catalog, 'alias': 'lake', 'options': {'data_path': data.as_posix()}}],
               'settings': settings, 'config_options': {'temp_directory': (root/'spill').as_posix()}}
    (root/'profiles.yml').write_text(json.dumps({'duckfleet': {'target': 'native', 'outputs': {'native': profile}}}))
    dbt = shutil.which('dbt')
    assert dbt, 'dbt executable is required'
    # These paths belong exclusively to this invocation of TemporaryDirectory.
    def open_lake():
        db = duckdb.connect(config=settings)
        db.execute('LOAD ducklake')
        locator = catalog.replace("'", "''")
        files = data.as_posix().replace("'", "''")
        db.execute(f"ATTACH '{locator}' AS lake (DATA_PATH '{files}')")
        return db

    report = {'demo_source': '34ffc0a5fa6564a0d87691d347c4d1b7d8f12ce9', 'scale': scale,
              'free_bytes_before': shutil.disk_usage(root).free, 'engine_settings': settings,
              'versions': {package: importlib.metadata.version(package) for package in ('dbt-core','dbt-duckdb','duckdb')},
              'phases': {}}
    subprocess.run([dbt, 'deps', '--profiles-dir', str(root)], check=True)
    for phase in ('fresh', 'incremental', 'changed', 'repeated'):
        target = output/phase
        fact = (1_010_000 if phase == 'incremental' else 1_000_000) * scale
        variables = {'demo_scale': scale, 'event_cutoff': fact}
        selection = ['--full-refresh']
        if phase == 'incremental':
            selection = ['--select', 'fact_events']
        elif phase in {'changed','repeated'}:
            selection = ['--select','stg_customer_regions','customer_regions','customer_region_history']
            variables['customer_region_revision'] = 2
        stats = measure_build([dbt, 'build', '--profiles-dir', str(root), '--target-path', str(target), '--threads', '1',
                               *selection, '--vars', json.dumps(variables)], root/'spill')
        obs = check_build(target, phase)
        obs['resources'] = stats
        with closing(open_lake()) as db:
            db.execute('USE lake.scale_trial')
            if phase in {'fresh','incremental'}:
                obs['row_checks'] = check_data(db, scale, fact)
                obs['live_files'] = measure_files(db, data)
            else:
                obs['snapshot'] = check_snapshot(db)
        report['phases'][phase] = obs
        (output/'verification.json').write_text(json.dumps(report, indent=2))
        print(phase, obs['status_counts'], obs.get('live_files'), obs.get('snapshot'), flush=True)
    with closing(open_lake()) as db:
        db.execute('DROP SCHEMA lake.scale_trial CASCADE')
        assert db.execute("SELECT count(*) FROM information_schema.schemata WHERE catalog_name='lake' "
                          "AND schema_name='scale_trial'").fetchone()[0] == 0
    report['schema_removed'] = True
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--scale', type=int, choices=(1,10,100), required=True)
    parser.add_argument('--scratch', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    args.scratch.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(args.scratch).free
    print(f'Free scratch space: {free:,} bytes', flush=True)
    if args.scale == 100 and free < 120 * 2**30:
        raise SystemExit('Scale 100 needs space for data, spill and retained objects on this fixture.')
    os.environ.update(DBT_SEND_ANONYMOUS_USAGE_STATS='false', DBT_USE_COLORS='false', PYTHONUTF8='1')
    with tempfile.TemporaryDirectory(dir=args.scratch, prefix='scale-trial-') as tmp:
        work = Path(tmp).resolve()
        memory, spill = ('8GiB','72GiB') if args.scale == 100 else ('4GB','8GB')
        result = run_trial(args.scale, work, args.output, memory, spill)
    assert not work.exists()
    result['fixture_removed'] = True
    (args.output/'verification.json').write_text(json.dumps(result, indent=2)+'\n')
