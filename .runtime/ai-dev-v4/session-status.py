#!/usr/bin/env python3
"""One read-only snapshot of OpenCode 2.3.0 reviewer sessions in this project."""
import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys
import time

DB = Path('/Users/devrunner/opencode-local-v4-splash/runtime/data/opencode/opencode.db')
MAX_MESSAGES = 200
MAX_PARTS = 300


def obj(value):
    value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError('Unexpected stored JSON object')
    return value


def seconds(start, end):
    return round(max(0, end - start) / 1000, 1) if isinstance(start, int) and isinstance(end, int) else None


def scope_path(value, project):
    if not isinstance(value, str) or not value:
        return None
    path = Path(value)
    if not path.is_absolute():
        path = project / path
    try:
        return path.resolve().relative_to(project).as_posix()
    except (OSError, ValueError, RuntimeError):
        return None


def summarize(conn, row, project, now):
    sid = row['id']
    busy, idle = row['time_busy'], row['time_idle']
    active = busy is not None and (idle is None or busy > idle)
    boundary = conn.execute("SELECT seq FROM session_message WHERE session_id=? AND type='idle' ORDER BY seq DESC LIMIT 1", (sid,)).fetchone()
    if active:
        lower = boundary['seq'] if boundary else -1
        upper = 9223372036854775807
    else:
        upper = boundary['seq'] if boundary else 9223372036854775807
        prev = conn.execute("SELECT seq FROM session_message WHERE session_id=? AND type='idle' AND seq<? ORDER BY seq DESC LIMIT 1", (sid, upper)).fetchone()
        lower = prev['seq'] if prev else -1
    start_row = conn.execute("SELECT time_created FROM session_message WHERE session_id=? AND seq>? AND seq<=? AND type='user' ORDER BY seq LIMIT 1", (sid, lower, upper)).fetchone()
    start = start_row['time_created'] if start_row else busy
    messages = conn.execute('SELECT id,type,seq,time_created,time_updated,data FROM session_message WHERE session_id=? AND seq>? AND seq<=? ORDER BY seq DESC LIMIT ?', (sid, lower, upper, MAX_MESSAGES + 1)).fetchall()
    parts = conn.execute('SELECT p.message_id,p.type,p.call_id,p.time_created,p.time_updated,p.data FROM session_part p JOIN session_message m ON p.message_id=m.id AND p.session_id=m.session_id WHERE p.session_id=? AND m.seq>? AND m.seq<=? ORDER BY m.seq DESC,p.ordinal DESC LIMIT ?', (sid, lower, upper, MAX_PARTS + 1)).fetchall()
    recent = messages[:MAX_MESSAGES]
    recent_parts = parts[:MAX_PARTS]
    latest = max([row['time_updated'], *[m['time_updated'] for m in recent], *[p['time_updated'] for p in recent_parts]])
    calls = Counter()
    tool_states = Counter()
    repeated = Counter()
    errors = []
    shell_checks = []
    last_tools = []
    reported_files = set()
    assistant_row = next((m for m in recent if m['type'] == 'assistant'), None)
    assistant = obj(assistant_row['data']) if assistant_row else None
    latest_assistant_tool = None
    seen_calls = set()
    for p in recent_parts:
        if p['type'] != 'tool':
            continue
        data = obj(p['data'])
        call = p['call_id'] or data.get('id')
        if call and call in seen_calls:
            continue
        if call:
            seen_calls.add(call)
        name = str(data.get('name', 'unknown'))[:60]
        state = data.get('state') or {}
        status = str(state.get('status', 'unknown'))[:30]
        metadata = state.get('metadata') or {}
        if name == 'shell' and status == 'completed' and metadata.get('status') == 'running':
            status = 'background_running'
        calls[name] += 1
        tool_states[status] += 1
        if assistant_row and p['message_id'] == assistant_row['id'] and latest_assistant_tool is None:
            latest_assistant_tool = status
        args = state.get('input')
        if isinstance(args, dict):
            digest = hashlib.sha256(json.dumps(args, sort_keys=True, ensure_ascii=True).encode()).hexdigest()
            repeated[(name, digest)] += 1
        if name == 'shell' and isinstance(args, dict) and len(shell_checks) < 5:
            command = args.get('command', '')
            if isinstance(command, str) and re.search(r'\b(?:pytest|unittest|check_project\.py|RUN_TESTS_macos_linux\.command|CHECK_macos_linux\.command)\b', command):
                exit_code = metadata.get('exit')
                shell_checks.append({'status': status, 'exit': exit_code if type(exit_code) is int else None, 'updated_ms': p['time_updated']})
        if len(last_tools) < 8:
            last_tools.append({'tool': name, 'status': status, 'updated_ms': p['time_updated']})
        if status == 'error' and len(errors) < 5:
            errors.append({'tool': name, 'updated_ms': p['time_updated']})
        if status == 'completed' and name in ('edit', 'write', 'patch'):
            # Tool metadata is evidence of a reported change, not verified disk contents.
            for f in (state.get('metadata') or {}).get('files', []) or []:
                value = f if isinstance(f, str) else (f.get('path') or f.get('file') or f.get('resource')) if isinstance(f, dict) else None
                rel = scope_path(value, project)
                if rel is not None:
                    reported_files.add(rel)
    for m in recent:
        if m['type'] != 'assistant':
            continue
        snapshot = obj(m['data']).get('snapshot') or {}
        for f in snapshot.get('files', []) or []:
            rel = scope_path(f, project)
            if rel is not None:
                reported_files.add(rel)
    phase = 'recorded_idle' if not active and idle is not None else 'unknown'
    if active:
        phase = 'recorded_busy_unknown_phase'
        if latest_assistant_tool in ('running', 'streaming', 'background_running'):
            phase = 'tool_running_or_streaming_recorded'
        elif assistant:
            timing = assistant.get('time') or {}
            if timing.get('completed'):
                phase = 'busy_between_recorded_steps'
            elif timing.get('streamed'):
                phase = 'provider_stream_ended_recorded'
            elif timing.get('firstToken'):
                phase = 'generation_started_recorded'
            else:
                phase = 'awaiting_first_recorded_token_or_unpersisted_activity'
    return {'session_id': sid, 'parent_id': row['parent_id'], 'agent': row['agent'],
            'state': 'busy_recorded' if active else 'idle_recorded' if idle is not None else 'unknown',
            'last_idle_outcome': row['idle_outcome'], 'phase': phase,
            'assignment_started_ms': start, 'execution_started_ms': busy,
            'assignment_elapsed_s': seconds(start, now if active else idle),
            'last_recorded_activity_ms': latest, 'seconds_since_last_record': seconds(latest, now),
            'window_messages': len(recent), 'window_parts': len(recent_parts),
            'window_truncated': len(messages) > MAX_MESSAGES or len(parts) > MAX_PARTS,
            'tools': dict(calls), 'tool_states': dict(tool_states), 'recent_tools': last_tools,
            'repeated_tool_inputs': [{'tool': name, 'count': count} for (name, _), count in repeated.most_common(5) if count > 1],
            'recent_tool_errors': errors, 'possible_test_or_check_shell_calls': shell_checks,
            'reported_changed_paths': sorted(reported_files)[:30]}


def inspect(db, project, session=None, now=None):
    project = project.resolve(strict=True)
    if not project.is_dir():
        raise ValueError('Project must be a directory')
    if not db.is_file():
        raise FileNotFoundError('OpenCode session database not found')
    now = int(time.time() * 1000) if now is None else now
    deadline = time.monotonic() + 5
    with closing(sqlite3.connect(db.resolve(strict=True).as_uri() + '?mode=ro', uri=True, timeout=1)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA query_only=ON')
        conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 1000)
        conn.execute('BEGIN')
        query = ('SELECT id,parent_id,agent,time_created,time_updated,time_busy,time_idle,idle_outcome '
                 'FROM session_v2 WHERE directory=? AND parent_id IS NOT NULL AND time_archived IS NULL AND agent=?')
        args = [str(project), 'reviewer']
        if session is not None:
            query += ' AND id=?'
            args.append(session)
        query += ' ORDER BY time_updated DESC LIMIT 11'
        rows = conn.execute(query, args).fetchall()
        if session is not None and not rows:
            raise ValueError('No matching reviewer session in this project')
        active_rows = [r for r in rows if r['time_busy'] is not None and (r['time_idle'] is None or r['time_busy'] > r['time_idle'])]
        chosen = rows if session is not None or len(rows) == 1 else active_rows if len(active_rows) == 1 and len(rows) <= 10 else []
        summaries = [summarize(conn, row, project, now) for row in chosen]
        candidates = [{'session_id': r['id'], 'parent_id': r['parent_id'], 'recorded_busy': r in active_rows,
                       'execution_started_ms': r['time_busy'], 'last_recorded_session_update_ms': r['time_updated']} for r in rows[:10]]
    return {'project': str(project), 'observed_at_ms': now, 'sessions': summaries,
            'session_candidates': candidates, 'session_list_truncated': len(rows) > 10,
            'limits': 'Persisted snapshot, not live liveness or proof of a hang. Repeated inputs are evidence to assess, not proof of no progress. Reported paths and completed tools do not prove acceptance. Possible test/check calls are identified from command text; an exit code alone is not a test result. No raw arguments, reasoning, or file contents returned.'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--session', help='Exact reviewer sessionID from subagent; omit to list recent reviewer sessions in cwd')
    args = parser.parse_args()
    try:
        print(json.dumps(inspect(DB, Path.cwd(), args.session), ensure_ascii=False, indent=2))
        return 0
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
        print(json.dumps({'status': 'UNKNOWN', 'error': str(exc)[:300], 'limits': 'No session state inferred from a failed read.'}, ensure_ascii=False))
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
