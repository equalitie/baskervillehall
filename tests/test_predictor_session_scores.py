import logging

import pytest

pred = pytest.importorskip('baskervillehall.baskervillehall_predictor')


class _Cur:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append(('execute', sql.strip().split()[0]))


class _Conn:
    def __init__(self, log):
        self.log = log

    def cursor(self):
        return _Cur(self.log)

    def commit(self):
        self.log.append(('commit',))

    def close(self):
        pass


def _predictor(monkeypatch, log):
    p = object.__new__(pred.BaskervillehallPredictor)
    p.logger = logging.getLogger('test')
    p.postgres_connection = {'host': 'x'}
    p._session_score_rows = []
    p._session_score_flushed = 0.0
    p._session_score_table_ready = False
    monkeypatch.setattr(pred.psycopg2, 'connect', lambda **kw: _Conn(log))
    monkeypatch.setattr(pred.psycopg2.extras, 'execute_values',
                        lambda cur, sql, rows, page_size=None: log.append(('insert', len(rows))))
    return p


def test_flush_writes_buffered_rows_once_a_minute(monkeypatch):
    log = []
    p = _predictor(monkeypatch, log)
    p._session_score_rows = [('example.org', '1.2.3.4', 's1', '2026-12-07 12:00:00', 42, False, True, 7, 30.0, True, 'ua')] * 3
    p._flush_session_scores()
    assert ('insert', 3) in log and ('commit',) in log
    assert p._session_score_rows == []
    # within the minute nothing is written
    log.clear()
    p._session_score_rows = [('example.org', '1.2.3.4', 's2', '2026-12-07 12:01:00', 50, False, False, 5, 10.0, False, 'ua')]
    p._flush_session_scores()
    assert log == [] and len(p._session_score_rows) == 1


def test_flush_without_rows_does_not_connect(monkeypatch):
    log = []
    p = _predictor(monkeypatch, log)
    p._flush_session_scores(force=True)
    assert log == []
