import pandas as pd

from lakehouse.transform import _build_sessions


def test_sessions_split_on_gap_over_threshold():
    events = pd.DataFrame([
        {"event_id": "1", "event_type": "page_view", "event_ts": pd.Timestamp("2026-01-01 10:00:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},
        {"event_id": "2", "event_type": "search", "event_ts": pd.Timestamp("2026-01-01 10:20:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},  # 20 min gap: same session
        {"event_id": "3", "event_type": "page_view", "event_ts": pd.Timestamp("2026-01-01 11:00:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},  # 40 min gap: new session
    ])
    sessions = _build_sessions(events)
    assert len(sessions) == 2
    assert sessions["n_events"].tolist() == [2, 1]


def test_sessions_are_independent_per_user():
    events = pd.DataFrame([
        {"event_id": "1", "event_type": "page_view", "event_ts": pd.Timestamp("2026-01-01 10:00:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},
        {"event_id": "2", "event_type": "page_view", "event_ts": pd.Timestamp("2026-01-01 10:00:30"),
         "user_id": "u2", "seller_key": 1, "session_id": "s"},
    ])
    sessions = _build_sessions(events)
    assert len(sessions) == 2  # different users, never merged into one session despite the tiny gap


def test_session_flags_funnel_completion():
    events = pd.DataFrame([
        {"event_id": "1", "event_type": "page_view", "event_ts": pd.Timestamp("2026-01-01 10:00:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},
        {"event_id": "2", "event_type": "checkout", "event_ts": pd.Timestamp("2026-01-01 10:01:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},
        {"event_id": "3", "event_type": "order_paid", "event_ts": pd.Timestamp("2026-01-01 10:02:00"),
         "user_id": "u1", "seller_key": 1, "session_id": "s"},
    ])
    sessions = _build_sessions(events)
    assert len(sessions) == 1
    assert bool(sessions.iloc[0]["reached_checkout"]) is True
    assert bool(sessions.iloc[0]["reached_order"]) is True
