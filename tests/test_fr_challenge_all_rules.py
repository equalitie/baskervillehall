import logging
from datetime import datetime, timedelta, timezone

from baskervillehall import incident_first_responder as fr
from baskervillehall.daily_report import DailyReport

WIN = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36'
BOTNET = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36'


class _Cur:
    def __init__(self, rows):
        self.rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        pass

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class _Conn:
    def __init__(self, rows):
        self.rows = rows

    def cursor(self):
        return _Cur(self.rows)

    def commit(self):
        pass


def _responder():
    r = object.__new__(fr.IncidentFirstResponder)
    r.logger = logging.getLogger('test')
    r.challenge_all_ttl_minutes = 30
    r._deferred_challenge_all = {}
    r._common_uas = {WIN}
    r.dnet_partition_map = {'dnext1': 0}
    return r


class _SeqConn:
    """Answers each fetchone/fetchall with the next scripted result."""
    def __init__(self, *results):
        self.results = list(results)

    def cursor(self):
        conn = self

        class C(_Cur):
            def fetchone(self_):
                return conn.results.pop(0)

            def fetchall(self_):
                return conn.results.pop(0)
        return C([])

    def commit(self):
        pass


def test_origin_stress():
    r = _responder()
    assert r._origin_stressed(_SeqConn((0,), (1000, 10)), 'example.org') is None
    assert 'down' in r._origin_stressed(_SeqConn((2,), (0, 0)), 'example.org')
    assert '5xx' in r._origin_stressed(_SeqConn((0,), (1000, 300)), 'example.org')
    assert r._origin_stressed(_SeqConn((0,), (20, 20)), 'example.org') is None  # too few hits


def test_renewal_only_while_origin_suffers():
    r = _responder()
    saved, sent = [], []
    r._save_action = lambda conn, incident_id, host, rec: saved.append((incident_id, rec['ttl_minutes']))
    r._send_challenge_all = lambda conn, host, ttl_seconds, reason: sent.append((host, ttl_seconds))
    r._origin_stressed = lambda conn, host: 'origin 5xx 300/1000' if host == 'sick.org' else None
    soon = datetime.now(timezone.utc) + timedelta(seconds=30)
    later = datetime.now(timezone.utc) + timedelta(minutes=20)
    r._renew_challenge_all_open_incidents(_Conn([('sick.org', soon, 7), ('fine.org', soon, 8), ('other.org', later, 9)]))
    assert saved == [(7, 30)]
    assert sent == [('sick.org', 1800)]


def test_attack_asns_are_networks_absent_from_normal_traffic():
    r = _responder()
    r._get_asn_stats = lambda conn, incident_id: [
        {'asn_name': 'M247 Europe SRL', 'pct': 35.0}, {'asn_name': 'Datacamp Limited', 'pct': 27.0},
        {'asn_name': 'Google LLC', 'pct': 20.0}, {'asn_name': 'Tiny Net', 'pct': 2.0}]
    normal = [('Google LLC', 89.8), ('Datacamp Limited', 0.8)]
    assert r._attack_asns(_SeqConn(normal), 1, 'example.org') == ['M247 Europe SRL', 'Datacamp Limited']
    # the site's own audience network dominating is not an attack network
    r._get_asn_stats = lambda conn, incident_id: [{'asn_name': 'Google LLC', 'pct': 80.0}]
    assert r._attack_asns(_SeqConn(normal), 1, 'example.org') == []


def test_blocker_challenges_ips_from_attack_networks():
    from baskervillehall.first_responder_blocker import FirstResponderBlocker
    b = object.__new__(FirstResponderBlocker)
    b._static_ua_blocks, b._fingerprints, b._blocked_ips = {}, {}, {}
    b._actions = {'example.org': {'action': 'challenge_asn', 'target': {'M247 Europe SRL'},
                                  'fingerprints': set(), 'crawlers': set()}}
    sent = []
    b._send_block = lambda host, ip, country, asn, action, dnet, ua, command_name='block_ip', **kw: \
        sent.append((ip, command_name))
    assert b.process('example.org', '1.2.3.4', 'DE', 'M247 Europe SRL', 'US')
    assert not b.process('example.org', '5.6.7.8', 'US', 'Comcast', 'US')
    # the site's main country is never touched
    assert not b.process('example.org', '9.9.9.9', 'US', 'M247 Europe SRL', 'US')
    assert sent == [('1.2.3.4', 'challenge_ip')]


def test_common_browser_ua_is_not_fingerprinted():
    rec = {'action': 'challenge_ua', 'target': [WIN, BOTNET], 'reasoning': ''}
    stats = [{'ua': WIN, 'pct': 40.0}, {'ua': BOTNET, 'pct': 50.0}]
    fps = [{'fingerprint': 'abc', 'pct': 90.0}]
    out = _responder()._resolve_ua_targets(rec, stats, host='example.org', fingerprint_stats=fps)
    assert out['action'] == 'challenge_ua_fingerprint'
    assert BOTNET in out['target'] and WIN not in out['target']
    assert 'common browser' in out['reasoning']


def test_unknown_dnet_is_logged_once(caplog):
    r = _responder()
    with caplog.at_level(logging.WARNING):
        assert r._dnet_partition('geneva', 'example.org') == -1
        assert r._dnet_partition('geneva', 'example.org') == -1
        assert r._dnet_partition('dnext1', 'example.org') == 0
        assert r._dnet_partition('-', 'unknown.org') == -1
    assert sum('UNKNOWN DNET' in m for m in caplog.messages) == 1


def test_daily_report_warns_about_unmapped_dnet():
    data = {'unmapped_dnet': [{'host': 'example.org', 'dnet': 'geneva', 'actions': 14}]}
    level, reasons = DailyReport.severity(data)
    assert any('example.org' in r['reason'] and 'geneva' in r['reason'] for r in reasons)


def test_click_ignores_a_baseline_that_learned_the_bot():
    farm = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36'
    r = _responder()
    r._get_ua_stats = lambda conn, incident_id: [{'ua': farm, 'pct': 70.0}]
    r._get_normal_ua_traffic = lambda conn, host: {farm: 30.0}   # the site's baseline already contains the farm
    rows = lambda: _SeqConn((1000,), [(farm, 600, 500, 100)])
    incident = {'id': 1, 'host': 'example.org'}
    r._common_uas = {WIN}                                         # the farm UA is not a common browser
    assert [c['ua'] for c in r._altcha_click_candidates(rows(), incident)] == [farm]
    r._common_uas = set()                                         # list not loaded: fall back to the baseline
    assert r._altcha_click_candidates(rows(), incident) == []
