# -*- coding: utf-8 -*-
"""What banjax did with a request, from the nginx log fields banjax_decision and the status.

Traffic counts include requests answered with a challenge page, so a spike that continues
under challenge_all says nothing about whether the challenge works. These buckets do.
"""

PASSED_DECISIONS = frozenset({
    'ShaChallengePassed',
    'AltChaChallengePassed',
    'AltChaClickChallengePassed',
    'ShaChallengePassedByAltCha',
})

BUCKETS = ('served', 'passed', 'challenged', 'blocked', 'rate_limited')


# nginx locations that never go through banjax: static files (usually from the edge cache)
# and the http -> https redirect. Counting them would show "served without a challenge"
# for every asset a browser loads after passing the challenge.
NOT_CHECKED_LOCATIONS = frozenset({'static_file', 'redir_to_ssl'})


def classify(banjax_decision, status, loc_in=None):
    """Return one of BUCKETS, or None for requests banjax never checks (see NOT_CHECKED_LOCATIONS).

    served        content served, no challenge involved (includes cache hits)
    passed        content served after the client passed a challenge (valid cookie)
    challenged    a challenge page was served instead of the content
    blocked       banjax block page or ban
    rate_limited  429 from a rate-limit rule
    """
    if loc_in in NOT_CHECKED_LOCATIONS:
        return None
    d = banjax_decision or ''
    if d in PASSED_DECISIONS:
        return 'passed'
    if 'Block' in d or d.startswith('TooManyFailed'):
        return 'blocked'
    if d.endswith('Exception'):
        return 'served'
    if 'Challenge' in d or d == 'PasswordProtectedPath':
        return 'challenged'
    try:
        code = int(status or 0)
    except (TypeError, ValueError):
        code = 0
    # A 403/429 with NoMention or *AccessGranted comes from the origin, not from banjax.
    if code == 429 and d in ('', '-'):
        # Before the deflect dev deploy of 2026-11-06 challenge pages were logged with '-'.
        return 'challenged'
    if code == 429 and d != 'NoMention' and 'AccessGranted' not in d:
        return 'rate_limited'
    return 'served'


def is_passed(banjax_decision):
    return (banjax_decision or '') in PASSED_DECISIONS


def is_failed(banjax_decision):
    """The client failed a challenge (SHA, ALTCHA or click) and banjax blocked it. Password
    challenges are left out: people who do not know a password are not bots."""
    d = banjax_decision or ''
    if 'Password' in d:
        return False
    return d == 'FailedChallengeBlock' or d.startswith('TooManyFailed')


def altcha_click_event(banjax_decision):
    """'shown' for a one-click AltCha challenge page (any source: ip, session, ua, host, sitewide),
    'passed' for the request right after a solved one, else None. Banjax logs the pass only on that
    request; the rest of the visit is logged with '-'."""
    d = banjax_decision or ''
    if d == 'AltChaClickChallengePassed':
        return 'passed'
    if 'AltChaClickChallenge' in d and not d.startswith('TooManyFailed'):
        return 'shown'
    return None
