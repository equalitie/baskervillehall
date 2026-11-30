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


def test_first_challenge_all_keeps_base_ttl():
    assert _responder()._challenge_all_ttl_minutes(_Conn([]), 'example.org', 30) == 30


def test_repeated_challenge_all_doubles_up_to_the_cap():
    r = _responder()
    assert r._challenge_all_ttl_minutes(_Conn([(30,)]), 'example.org', 30) == 60
    assert r._challenge_all_ttl_minutes(_Conn([(120,)]), 'example.org', 30) == 240
    assert r._challenge_all_ttl_minutes(_Conn([(240,)]), 'example.org', 30) == fr.CHALLENGE_ALL_MAX_TTL_MINUTES


def test_challenge_all_expiring_during_open_incident_is_renewed():
    r = _responder()
    saved, sent = [], []
    r._save_action = lambda conn, incident_id, host, rec: saved.append((incident_id, rec['ttl_minutes']))
    r._send_challenge_all = lambda conn, host, ttl_seconds, reason: sent.append((host, ttl_seconds))
    r._challenge_all_ttl_minutes = lambda conn, host, base: 60
    soon = datetime.now(timezone.utc) + timedelta(seconds=30)
    later = datetime.now(timezone.utc) + timedelta(minutes=20)
    r._renew_challenge_all_open_incidents(_Conn([('example.org', soon, 7), ('other.org', later, 8)]))
    assert saved == [(7, 60)]
    assert sent == [('example.org', 3600)]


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
