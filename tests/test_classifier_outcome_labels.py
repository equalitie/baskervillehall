import pytest

from baskervillehall import mitigation


def test_failed_challenge_decisions():
    for d in ('FailedChallengeBlock', 'TooManyFailedChallenges', 'TooManyFailedAltChaChallenges'):
        assert mitigation.is_failed(d)
    for d in ('AltChaChallengePassed', 'ExpiringChallenge', '-', '', None, 'TooManyFailedPassword'):
        assert not mitigation.is_failed(d)


def _trainer():
    return pytest.importorskip('baskervillehall.baskervillehall_classifier_trainer')


def test_labels_come_from_the_edge_outcome():
    trainer = _trainer()
    failed = {'1.1.1.1'}
    assert trainer._label_by_outcome('1.1.1.1', False, failed) == 1
    assert trainer._label_by_outcome('1.1.1.1', True, failed) == 1      # the IP failed elsewhere
    assert trainer._label_by_outcome('2.2.2.2', True, failed) == 0
    assert trainer._label_by_outcome('2.2.2.2', False, failed) is None


def test_declared_bots_are_left_out():
    trainer = _trainer()
    assert trainer._is_declared_bot({'bot_ua': True})
    assert trainer._is_declared_bot({'headless_ua': True})
    assert not trainer._is_declared_bot({'bot_ua': False, 'ai_bot_ua': False})
