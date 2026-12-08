from datetime import datetime, timezone

from baskervillehall.baskerville_rules import is_own_wp_cron
from baskervillehall.incident_first_responder import current_context_note


def test_own_wp_cron_only_for_the_site_itself_and_the_cron_path():
    assert is_own_wp_cron('example.org', 'WordPress/6.8.1; https://www.example.org', '/wp-cron.php')
    assert is_own_wp_cron('example.org', 'WordPress/6.8.1; https://example.org', '/wp-cron.php?doing_wp_cron=1')
    assert not is_own_wp_cron('example.org', 'WordPress/6.8.1; https://other.example', '/wp-cron.php')
    assert not is_own_wp_cron('example.org', 'WordPress/6.8.1; https://example.org', '/wp-login.php')
    assert not is_own_wp_cron('example.org', 'Mozilla/5.0', '/wp-cron.php')


def test_context_note_has_date_and_newest_versions():
    uas = {'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36',
           'Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/157.0.0.0 Mobile Safari/537.36',
           'Mozilla/5.0 (iPhone; CPU iPhone OS 27_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148'}
    note = current_context_note(uas, now=datetime(2026, 12, 8, tzinfo=timezone.utc))
    assert 'Today is 2026-12-08' in note and 'Chrome 158' in note and 'iOS 27' in note
    assert 'Never call a version fake' in current_context_note(())
