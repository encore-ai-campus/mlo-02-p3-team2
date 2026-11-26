"""Audit saved scenario reports and optional per-partition lag snapshots.

Reads local JSON only. It neither queries nor changes Kafka, MongoDB or AWS.
"""
import argparse
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path


def nonnegative_int(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f'{name} must be a nonnegative integer')
    return value


def timestamp_span_seconds(start, end):
    start, end = (datetime.fromisoformat(v.replace('Z', '+00:00')) for v in (start, end))
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError('Timezone-aware timestamps required')
    seconds = (end - start).total_seconds()
    if seconds < 0:
        raise ValueError('End timestamp precedes start')
    return seconds


def audit_recovery(report):
    if report.get('status') != 'passed' or report.get('phase') != 'done':
        raise ValueError('A completed, passed scenario report is required')
    before, after = report['baseline']['ledger'], report['final_snapshot']['ledger']
    added, removed = set(after) - set(before), set(before) - set(after)
    changed = sum(after.get(key) != value for key, value in before.items())
    if removed or changed:
        raise ValueError('Original fingerprint/event_time records changed or disappeared')
    checks = report['checks'].get('finish-spark', [])
    if len(added) != 1 or not any('작업 1건' in s for s in checks) or not any('중복 3회' in s for s in checks):
        raise ValueError('Unexpected recovery scenario or missing scenario assertions')
    repeats = nonnegative_int(report['duplicate_events_sent'], 'duplicate_events_sent')
    if repeats != 3:
        raise ValueError('This saved scenario expects exactly three duplicate deliveries')
    before_cp, after_cp = report['checkpoint_before'], report['checkpoint_after']
    if before_cp['binding_sha256'] != after_cp['binding_sha256'] or after_cp['commit'] <= before_cp['commit']:
        raise ValueError('Checkpoint binding or batch progression does not match the scenario')
    return {
        'scope': 'saved single-worker Spark-restart phase; not current production totals',
        'start_ledger_records': len(before), 'new_target_events': 1,
        'final_ledger_records': len(after), 'newly_stored_unique_events': len(added),
        'target_unstored_before_restart': 1, 'target_unstored_after_restart': 0,
        'duplicate_redeliveries': repeats, 'duplicate_extra_records': 0,
        'original_fingerprint_or_event_time_changes': changed,
        'final_failed_state_records': report['final_snapshot']['states'].get('failed', 0),
        'checkpoint_batch_ids': [before_cp['commit'], after_cp['commit']],
        'broker_wide_offset_lag': None,
        'basis': 'snapshots plus assertions in the passed recovery scenario',
    }


def audit_job(report):
    if report.get('passed') != len(report.get('checks', [])):
        raise ValueError('Passed check count mismatch')
    job = report['job_result']
    if job['status'] != 'completed':
        raise ValueError('Completed job required')
    expected_cases = {
        '같은 요청 키·다른 구간 거부 HTTP 409': '409',
        '잘못된 프레임 구간 거부 HTTP 422': '422',
        '없는 영상 파일 ID 거부 HTTP 404': '404',
        '없는 작업 조회 HTTP 404': '404',
    }
    if not all(case in report['checks'] for case in expected_cases):
        raise ValueError('Expected rejection scenario checks missing')
    latency = job['result']['feature_inference_ms']
    if isinstance(latency, bool) or not isinstance(latency, (float, int)) or not 0 <= latency < float('inf'):
        raise ValueError('Invalid feature duration')
    return {
        'scope': 'one saved coffee-video job; not mobile or ingestion-to-ledger latency',
        'samples': 1,
        'created_to_completed_state_seconds': timestamp_span_seconds(job['created_at'], job['updated_at']),
        'feature_inference_ms': latency,
        'expected_rejection_test_cases': dict(Counter(expected_cases.values())),
        'expected_rejection_case_count': len(expected_cases),
        'production_error_rate': None,
    }


def offset_lag(rows):
    """Both offsets are exclusive next offsets, with the same topic/partition scope."""
    seen, result = set(), []
    unknown = False
    for row in rows:
        topic, partition = row['topic'], nonnegative_int(row['partition'], 'partition')
        if not isinstance(topic, str) or not topic:
            raise ValueError('Nonempty topic required')
        key = (topic, partition)
        if key in seen:
            raise ValueError('Duplicate topic/partition snapshot')
        seen.add(key)
        end = nonnegative_int(row['kafka_end_offset_exclusive'], 'kafka_end_offset_exclusive')
        processed = row.get('spark_success_end_offset_exclusive')
        if processed is None:
            lag, unknown = None, True
        else:
            processed = nonnegative_int(processed, 'spark_success_end_offset_exclusive')
            if processed > end:
                raise ValueError('Processed offset exceeds end; inspect snapshot scope or reset')
            lag = end - processed
        result.append({'topic': topic, 'partition': partition, 'offset_lag': lag})
    return {'partitions': result, 'total_offset_lag': None if unknown or not result else sum(r['offset_lag'] for r in result),
            'unit': 'offset positions; not a count of unique application events'}


def load_report(path):
    raw = path.read_bytes()
    return json.loads(raw.decode('utf-8-sig')), hashlib.sha256(raw).hexdigest()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--recovery-report', type=Path)
    p.add_argument('--job-report', type=Path)
    p.add_argument('--offset-snapshot', type=Path)
    p.add_argument('--output', type=Path)
    args = p.parse_args()
    if not any((args.recovery_report, args.job_report, args.offset_snapshot)):
        p.error('Provide at least one saved report or offset snapshot')
    output = {'kind': 'local saved-record audit; no live service measurement'}
    for key, path, audit in [('recovery', args.recovery_report, audit_recovery),
                             ('job', args.job_report, audit_job)]:
        if path:
            data, digest = load_report(path)
            output[key] = {**audit(data), 'source_sha256': digest}
    if args.offset_snapshot:
        data, digest = load_report(args.offset_snapshot)
        output['offset_snapshot'] = {**offset_lag(data['partitions']), 'source_sha256': digest,
                                     'scope': data.get('scope'), 'captured_at': data.get('captured_at')}
    encoded = json.dumps(output, ensure_ascii=False, indent=2) + '\n'
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(encoded, encoding='utf-8')
    else:
        print(encoded, end='')


if __name__ == '__main__':
    main()
