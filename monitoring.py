"""P14: bounded, thread-safe aggregate telemetry; no message content or identifiers."""
from collections import Counter
from threading import Lock
import math
import json
import logging

API_COUNTERS = ('attempts', 'retries', 'successful_requests', 'failed_requests',
                'rate_limited', 'transient_errors', 'cooldown_skips', 'http_429', 'code_100410')
DESTINATIONS = ('private', 'VIP')

class SessionMetrics:
    def __init__(self):
        self.lock = Lock()
        self.counts = Counter()
        self.latency = {d: {'samples': 0, 'sum_seconds': 0.0, 'max_seconds': None,
                            'unavailable': 0} for d in DESTINATIONS}
        self.last_cycle = None

    def add(self, key, count=1):
        with self.lock:
            self.counts[key] += count

    def acknowledgement(self, destination, seconds):
        with self.lock:
            self.counts['alert_ack_' + destination] += 1
            data = self.latency[destination]
            if type(seconds) not in (float, int) or not math.isfinite(seconds) or seconds < 0:
                data['unavailable'] += 1
                return
            data['samples'] += 1
            data['sum_seconds'] += seconds
            data['max_seconds'] = seconds if data['max_seconds'] is None else max(data['max_seconds'], seconds)

    def cycle(self, report, elapsed):
        expected, valid = len(report.expected), len(report.results)
        data = {'expected_pairs': expected, 'validated_pairs': valid,
                'missing_pairs': len(report.missing), 'unattempted_pairs': len(report.unattempted),
                'pair_attempts': sum(report.attempts.values()), 'recovered_pairs': report.recovered,
                'coverage_percent': 100 * valid / expected if expected else None,
                'scan_seconds': round(report.elapsed_seconds, 3), 'cycle_seconds': round(elapsed, 3),
                'stop_reason': report.stop_reason or 'none', 'dispatch': dict(report.dispatch_counts),
                'dispatch_deferred_pairs': len(report.dispatch_deferred)}
        data['timeframes'] = {}
        for tf in ('1h', '1d'):
            exp = sum(pair[1] == tf for pair in report.expected)
            ok = sum(pair[1] == tf for pair in report.results)
            data['timeframes'][tf] = {'expected': exp, 'validated': ok}
        with self.lock:
            self.counts['reported_cycles'] += 1
            for key in ('expected_pairs', 'validated_pairs', 'missing_pairs', 'unattempted_pairs', 'pair_attempts', 'recovered_pairs', 'dispatch_deferred_pairs'):
                self.counts[key] += data[key]
            for tf, values in data['timeframes'].items():
                for key, count in values.items():
                    self.counts[f'{tf}_{key}'] += count
            self.counts['cycles_incomplete'] += int(valid != expected or not expected or bool(report.stop_reason) or bool(report.dispatch_deferred))
            for key, count in data['dispatch'].items():
                self.counts['dispatch_' + key] += count
            self.last_cycle = data
        logging.info('P14 cycle report %s', json.dumps(data, sort_keys=True, allow_nan=False))

    def snapshot(self, api, elapsed):
        with self.lock:
            counts = dict(self.counts)
            latency = {d: {**v, 'mean_seconds': v['sum_seconds'] / v['samples'] if v['samples'] else None}
                       for d,v in self.latency.items()}
            last = None if self.last_cycle is None else {**self.last_cycle, 'dispatch': dict(self.last_cycle['dispatch']), 'timeframes': {k: dict(v) for k,v in self.last_cycle['timeframes'].items()}}
        expected = counts.get('expected_pairs', 0)
        return {'session_seconds': round(elapsed, 3), 'counts': counts,
                'coverage_percent': 100 * counts.get('validated_pairs', 0) / expected if expected else None,
                'alert_ack_latency': latency, 'last_cycle': last,
                'bingx': {k: api.get(k, 0) for k in API_COUNTERS}}


def private_summary(report):
    c, a = report['counts'], report['bingx']
    def n(key): return c.get(key, 0)
    def latency(d):
        x = report['alert_ack_latency'][d]
        return 'N/A' if x['mean_seconds'] is None else f"{x['mean_seconds']:.3f}s (n={x['samples']})"
    coverage = report['coverage_percent']
    cov = 'N/A' if coverage is None else f'{coverage:.2f}%'
    return ('Scanner session report (administrative)\n'
            f"Runtime: {report['session_seconds']/60:.1f} min\n"
            f"Cycles reported / errors: {n('reported_cycles')} / {n('cycle_errors')}\n"
            f"Coverage (reported cycles): {n('validated_pairs')}/{n('expected_pairs')} ({cov})\n"
            f"1H validated / expected: {n('1h_validated')}/{n('1h_expected')}\n"
            f"1D validated / expected: {n('1d_validated')}/{n('1d_expected')}\n"
            f"Missing / unattempted: {n('missing_pairs')} / {n('unattempted_pairs')}\n"
            f"Dispatch deferred / errors: {n('dispatch_deferred_pairs')} / {n('dispatch_worker_error')}\n"
            f"RSI matches: {n('signal_matches')}\n"
            f"New alert episodes / completed: {n('new_alert_episodes')} / {n('dispatch_sent')}\n"
            f"Alert acknowledgements private / VIP: {n('alert_ack_private')} / {n('alert_ack_VIP')}\n"
            f"Mean ACK delay private / VIP: {latency('private')} / {latency('VIP')}\n"
            f"Alert unconfirmed private / VIP: {n('alert_uncertain_private')} / {n('alert_uncertain_VIP')}\n"
            f"BingX attempts / retries / rate limits: {a['attempts']} / {a['retries']} / {a['rate_limited']}\n"
            f"Manual accepted / published: {n('manual_accepted')} / {n('manual_acknowledged')}\n"
            f"Manual failed / uncertain: {n('manual_failed')} / {n('manual_uncertain')}\n"
            f"Polling errors / unexpected receiver exits: {n('poll_errors')} / {n('receiver_unexpected_exit')}\n"
            'Counts are session events, not unique market coverage or proof of device delivery.')
