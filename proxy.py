from flask import Flask, request, Response
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

from postgrest.exceptions import APIError
from supabase import Client, ClientOptions, create_client

app = Flask(__name__)

SUPABASE_URL = os.environ.get('SUPABASE_URL', 'https://hvbupohxkifdqgzxiwhe.supabase.co').strip()
SUPABASE_SERVICE_ROLE_KEY = os.environ.get('SUPABASE_SERVICE_ROLE_KEY', 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Imh2YnVwb2h4a2lmZHFnenhpd2hlIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NjAxMDU1NTAsImV4cCI6MjA3NTY4MTU1MH0.AEpFQAgIESzKxEuVC7f5y9NbWIYuJGlJ4YfeMztfB3o').strip()

_supabase: Optional[Client] = None


def get_supabase() -> Optional[Client]:
    global _supabase
    if _supabase is not None:
        return _supabase
    if not SUPABASE_URL or not SUPABASE_SERVICE_ROLE_KEY:
        print('[iclock/cdata] SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY missing; DB ops skipped')
        return None
    # 10s so a stuck Supabase call releases the worker thread. Successful punches
    # finish in well under a second, so this does not change normal punch or poll flow.
    _supabase = create_client(
        SUPABASE_URL,
        SUPABASE_SERVICE_ROLE_KEY,
        options=ClientOptions(postgrest_client_timeout=10),
    )
    return _supabase


def text_response(body: str, status: int = 200) -> Response:
    return Response(body, status=status, mimetype='text/plain')


# --- Helper Functions to map raw hardware codes to readable text ---
def get_verify_method(type_code: int) -> str:
    methods = {
        0: 'Password',
        1: 'Fingerprint',
        3: 'Password',
        4: 'RFID Card',
        15: 'Face',
        200: 'Others',
    }
    return methods.get(type_code, 'Unknown')


def get_punch_type(status_code: int) -> str:
    statuses = {
        0: 'check-in',
        1: 'check-out',
        2: 'break-out',
        3: 'break-in',
        4: 'overtime-in',
        5: 'overtime-out',
    }
    return statuses.get(status_code, 'check-in')


def preprocess_biometric_iclock_line(table: str, line: str) -> str:
    """BIODATA lines often start with 'BIODATA Pin=...' (space) or 'BIODATA\\t...'."""
    s = line.strip()
    if table != 'BIODATA':
        return line
    upper = s.upper()
    if upper.startswith('BIODATA\t'):
        return s[8:].lstrip()
    if upper.startswith('BIODATA '):
        return s[8:].lstrip()
    return line


def preprocess_operlog_fp_line(line: str) -> Optional[str]:
    """OPERLOG fingerprint enrollments: 'FP PIN=...\\tFID=...\\tTMP=...'."""
    s = line.strip()
    upper = s.upper()
    if upper.startswith('FP\t'):
        return s[3:].lstrip()
    if upper.startswith('FP '):
        return s[3:].lstrip()
    return None


def parse_iclock_kv_line(line: str) -> Dict[str, str]:
    """Parse tab-delimited KEY=value pairs; keys uppercased."""
    bio_obj: Dict[str, str] = {}
    for pair in line.split('\t'):
        eq = pair.find('=')
        if eq == -1:
            continue
        k = pair[:eq].strip()
        v = pair[eq + 1 :].strip()
        if k:
            bio_obj[k.upper()] = v
    return bio_obj


def zk_push_biodata_type_to_biometric_type(type_code: int) -> str:
    """Map ZK push BIODATA Type to essl_biometrics.biometric_type (firmware-dependent)."""
    if type_code == 9:
        return 'FACE'
    if 0 <= type_code <= 8:
        return 'FINGERPRINT'
    return f'ZK_BIODATA_{type_code}'


def parse_iclock_int_field(bio_obj: Dict[str, str], key: str) -> Optional[int]:
    """Parse tab-delimited KEY=value field to int; missing or invalid → None."""
    v = bio_obj.get(key)
    if v is None or v == '':
        return None
    try:
        return int(v, 10)
    except ValueError:
        return None


def fetch_essl_biometrics_for_pins(
    supabase: Client,
    gym_id: str,
    essl_id_list: list,
) -> tuple:
    if not essl_id_list:
        return [], None

    def run_in(ids: list) -> tuple:
        try:
            q = (
                supabase.table('essl_biometrics')
                .select('id, essl_id, user_id, profile_gym_id, staff_id')
                .eq('gym_id', gym_id)
                .in_('essl_id', ids)
                .execute()
            )
            return (q.data or []), None
        except APIError as e:
            return None, e

    rows, err = run_in(essl_id_list)
    if err is not None and all(re.fullmatch(r'\d+', s) for s in essl_id_list):
        nums = [int(s, 10) for s in essl_id_list]
        return run_in(nums)
    return rows, err


# Stored on OPERLOG FP rows for schema compatibility; FINGERTMP download does not use them.
FP_BIODATA_TYPE = 0
FP_BIODATA_MAJOR_VER = 10
FP_BIODATA_MINOR_VER = 0
FP_BIODATA_FORMAT = 0


def build_fingerprint_fingertmp_update_command(entry: Dict[str, Any]) -> str:
    """Mirror OPERLOG FP upload format for download (devices that reject BIODATA)."""
    pin = entry['essl_id']
    fid = int(entry['fid'])
    valid = int(entry.get('valid') if entry.get('valid') is not None else 1)
    tmp = entry['tmp']
    size = int(entry.get('size') or 0)
    if size == 0 and tmp:
        size = len(tmp)
    return (
        f'DATA UPDATE FINGERTMP PIN={pin}\tFID={fid}\tSize={size}\tValid={valid}\tTMP={tmp}'
    )


def queue_fingerprint_fingertmp_updates(
    supabase: Client,
    gym_id: str,
    source_sn: str,
    templates: List[Dict[str, Any]],
) -> None:
    """Push enrolled fingerprints to other devices in the same gym via device_commands."""
    if not templates:
        return
    try:
        dev_res = (
            supabase.table('gym_devices')
            .select('serial_number')
            .eq('gym_id', gym_id)
            .execute()
        )
        target_sns = [
            str(r.get('serial_number') or '').strip()
            for r in (dev_res.data or [])
            if str(r.get('serial_number') or '').strip()
            and str(r.get('serial_number') or '').strip() != source_sn
        ]
        if not target_sns:
            print(
                '[iclock/cdata OPERLOG] no other gym devices for FINGERTMP sync',
                {'gymId': gym_id, 'sourceSn': source_sn, 'templateCount': len(templates)},
            )
            return

        rows: List[Dict[str, Any]] = []
        for sn in target_sns:
            for entry in templates:
                rows.append({
                    'gym_id': gym_id,
                    'device_sn': sn,
                    'command_string': build_fingerprint_fingertmp_update_command(entry),
                    'status': 'pending',
                    # Same delay as face biodata so USERINFO is sent first.
                    'is_biodata': True,
                })
        if rows:
            supabase.table('device_commands').insert(rows).execute()
            print(
                '[iclock/cdata OPERLOG] queued DATA UPDATE FINGERTMP',
                {
                    'gymId': gym_id,
                    'sourceSn': source_sn,
                    'targetDevices': len(target_sns),
                    'commands': len(rows),
                },
            )
    except APIError as err:
        print('[iclock/cdata OPERLOG] queue FINGERTMP commands failed:', err)
    except Exception as err:
        print('[iclock/cdata OPERLOG] queue FINGERTMP commands exception:', err)


def save_essl_biometric_templates(
    supabase: Client,
    gym_id: str,
    table_label: str,
    biometrics_to_insert: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Merge/upsert templates only for PINs already linked to a person.

    Skips device PINs with no existing essl_biometrics row that has user_id,
    profile_gym_id, or staff_id (avoids orphan inserts). Dashboard enrollment
    placeholders still receive templates via merge-by-id / upsert.

    Returns the templates that were saved (for follow-on device_commands).
    """
    if not biometrics_to_insert:
        return []

    pin_list = list({str(b['essl_id']).strip() for b in biometrics_to_insert if b.get('essl_id')})
    users_info, _ = fetch_essl_biometrics_for_pins(supabase, gym_id, pin_list)

    known_person_pins: Set[str] = set()
    user_map: Dict[str, str] = {}
    profile_gym_map: Dict[str, str] = {}
    staff_map: Dict[str, str] = {}
    if users_info:
        for u in users_info:
            eid = str(u.get('essl_id', '')).strip()
            if not eid:
                continue
            uid = u.get('user_id')
            pgid = u.get('profile_gym_id')
            sid = u.get('staff_id')
            if uid or pgid or sid:
                known_person_pins.add(eid)
            if uid and eid not in user_map:
                user_map[eid] = uid
            if pgid and eid not in profile_gym_map:
                profile_gym_map[eid] = pgid
            if sid and eid not in staff_map:
                staff_map[eid] = sid

    allowed: List[Dict[str, Any]] = []
    skipped_pins: List[str] = []
    for b in biometrics_to_insert:
        eid = str(b.get('essl_id', '')).strip()
        if eid in known_person_pins:
            allowed.append({
                **b,
                'user_id': user_map.get(eid) or b.get('user_id'),
                'profile_gym_id': profile_gym_map.get(eid) or b.get('profile_gym_id'),
                'staff_id': staff_map.get(eid) or b.get('staff_id'),
            })
        else:
            skipped_pins.append(eid)

    if skipped_pins:
        print(f'[iclock/cdata {table_label}] skip orphan PIN(s) (no person-linked row)', {
            'skippedPins': sorted(set(skipped_pins)),
            'count': len(skipped_pins),
        })

    if not allowed:
        return []

    allowed_pins = list({str(b['essl_id']).strip() for b in allowed})

    # Placeholder rows (e.g. profile-linked) often have biometric_type NULL. Upsert on
    # (gym_id, essl_id, biometric_type, fid) does not match NULL vs 'FINGERPRINT'/'FACE'.
    ph_res = (
        supabase.table('essl_biometrics')
        .select('id, essl_id, fid')
        .eq('gym_id', gym_id)
        .in_('essl_id', allowed_pins)
        .is_('biometric_type', 'null')
        .execute()
    )
    placeholder_by_pin_fid: Dict[Tuple[str, int], str] = {}
    placeholder_by_pin: Dict[str, str] = {}
    for row in ph_res.data or []:
        eid = str(row.get('essl_id', '')).strip()
        fid_v = row.get('fid')
        if not eid:
            continue
        if fid_v is not None:
            placeholder_by_pin_fid[(eid, int(fid_v))] = row['id']
        # First null-type row for this PIN (e.g. fid=0 placeholder + FP FID=6)
        if eid not in placeholder_by_pin:
            placeholder_by_pin[eid] = row['id']

    merge_by_id: List[Dict[str, Any]] = []
    upsert_rest: List[Dict[str, Any]] = []
    used_placeholder_ids: Set[str] = set()
    for b in allowed:
        eid = str(b['essl_id']).strip()
        key = (eid, int(b['fid']))
        pid = placeholder_by_pin_fid.get(key)
        if not pid:
            pid = placeholder_by_pin.get(eid)
        if pid and pid not in used_placeholder_ids:
            used_placeholder_ids.add(pid)
            merge_by_id.append({**b, 'id': pid})
        else:
            upsert_rest.append(b)

    if merge_by_id:
        supabase.table('essl_biometrics').upsert(
            merge_by_id,
            on_conflict='id',
        ).execute()
    if upsert_rest:
        supabase.table('essl_biometrics').upsert(
            upsert_rest,
            on_conflict='gym_id,essl_id,biometric_type,fid',
        ).execute()
    print(
        f'[iclock/cdata {table_label}] saved {len(allowed)} template(s) '
        f'(merge_by_id={len(merge_by_id)}, upsert={len(upsert_rest)}, '
        f'skipped_orphans={len(skipped_pins)})'
    )
    return allowed


def punch_timestamp_to_iso(timestamp: Optional[str]) -> Optional[str]:
    if not timestamp:
        return None
    s = timestamp.strip()
    dt: Optional[datetime] = None
    try:
        dt = datetime.fromisoformat(s.replace(' ', 'T', 1))
    except ValueError:
        for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M:%S.%f'):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except ValueError:
                continue
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


BIODATA_COMMAND_SEND_DELAY_SEC = 20
# Reclaim only rows with sent_at set (post-migration). Historical sent (sent_at NULL) stay untouched.
SENT_ACK_TIMEOUT_SEC = int(os.environ.get('ESSL_SENT_ACK_TIMEOUT_SEC', '300'))
MAX_COMMAND_RETRIES = int(os.environ.get('ESSL_MAX_COMMAND_RETRIES', '3'))

# When False (migration not applied), skip sent_at / retry_count / auto-reclaim; ACK→completed still attempted.
_DEVICE_CMD_TRACKING_ENABLED = True


def _parse_device_command_created_at(created_at: Any) -> Optional[datetime]:
    if created_at is None:
        return None
    if isinstance(created_at, datetime):
        dt = created_at
    else:
        s = str(created_at).strip()
        if not s:
            return None
        if s.endswith('Z'):
            s = s[:-1] + '+00:00'
        dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _device_command_ready_to_send(command: Dict[str, Any], now: datetime) -> bool:
    if not command.get('is_biodata'):
        return True
    dt = _parse_device_command_created_at(command.get('created_at'))
    if dt is None:
        return True
    return now >= dt + timedelta(seconds=BIODATA_COMMAND_SEND_DELAY_SEC)


def _api_error_mentions_missing_column(err: BaseException) -> bool:
    """True only when PostgREST/Postgres complains about our new tracking columns."""
    msg = str(err).lower()
    col_hit = 'sent_at' in msg or 'retry_count' in msg
    if not col_hit:
        return False
    return (
        'does not exist' in msg
        or 'could not find' in msg
        or 'schema cache' in msg
        or '42703' in msg
        or 'pgrst204' in msg
    )


def _mark_device_command_sent(sb: Client, command_id: int) -> None:
    """Mark command sent; set sent_at when tracking columns exist."""
    global _DEVICE_CMD_TRACKING_ENABLED
    now_iso = datetime.now(timezone.utc).isoformat()
    if _DEVICE_CMD_TRACKING_ENABLED:
        try:
            sb.table('device_commands').update({
                'status': 'sent',
                'sent_at': now_iso,
            }).eq('id', command_id).execute()
            return
        except APIError as err:
            if _api_error_mentions_missing_column(err):
                print(
                    '[iclock] device_commands.sent_at missing — run migration '
                    '20260801_device_commands_sent_at_retry.sql; falling back'
                )
                _DEVICE_CMD_TRACKING_ENABLED = False
            else:
                raise
    sb.table('device_commands').update({'status': 'sent'}).eq('id', command_id).execute()


def reclaim_stale_sent_commands(sb: Client, sn: str) -> None:
    """
    Re-queue commands that were handed to the device but never ACKed.
    Only touches rows with sent_at IS NOT NULL (never re-floods pre-migration history).
    """
    global _DEVICE_CMD_TRACKING_ENABLED
    if not _DEVICE_CMD_TRACKING_ENABLED or not sn:
        return
    try:
        cutoff = (
            datetime.now(timezone.utc) - timedelta(seconds=SENT_ACK_TIMEOUT_SEC)
        ).isoformat()
        res = (
            sb.table('device_commands')
            .select('id, retry_count, sent_at')
            .eq('device_sn', sn)
            .eq('status', 'sent')
            .not_.is_('sent_at', 'null')
            .lt('sent_at', cutoff)
            .order('id', desc=False)
            .limit(50)
            .execute()
        )
        rows = res.data or []
        for row in rows:
            cmd_id = row.get('id')
            if cmd_id is None:
                continue
            retries = int(row.get('retry_count') or 0)
            if retries >= MAX_COMMAND_RETRIES:
                sb.table('device_commands').update({
                    'status': 'error',
                }).eq('id', cmd_id).eq('status', 'sent').execute()
                print(
                    f'[iclock] command {cmd_id} SN={sn} exceeded {MAX_COMMAND_RETRIES} '
                    f'retries after no ACK → error'
                )
                continue
            sb.table('device_commands').update({
                'status': 'pending',
                'retry_count': retries + 1,
                'sent_at': None,
            }).eq('id', cmd_id).eq('status', 'sent').execute()
            print(
                f'[iclock] reclaimed command {cmd_id} SN={sn} → pending '
                f'(retry {retries + 1}/{MAX_COMMAND_RETRIES}, no ACK within '
                f'{SENT_ACK_TIMEOUT_SEC}s)'
            )
    except APIError as err:
        if _api_error_mentions_missing_column(err):
            print(
                '[iclock] reclaim skipped — device_commands.sent_at/retry_count missing; '
                'run migration 20260801_device_commands_sent_at_retry.sql'
            )
            _DEVICE_CMD_TRACKING_ENABLED = False
        else:
            print('[iclock] reclaim_stale_sent_commands error:', err)
    except Exception as err:
        print('[iclock] reclaim_stale_sent_commands exception:', err)


def parse_devicecmd_acks(raw: str) -> List[Tuple[int, int]]:
    """Parse ZK/ADMS ACK body lines like ID=123&Return=0 (Return=0 means success)."""
    results: List[Tuple[int, int]] = []
    if not raw or not str(raw).strip():
        return results
    text = str(raw).strip()
    chunks = re.split(r'[\r\n]+', text)
    if len(chunks) == 1 and ('ID=' in text.upper() or 'ID =' in text.upper()):
        # Some firmwares POST one long query-string without newlines.
        chunks = re.split(r'(?=(?:^|[&\s])ID\s*=)', text, flags=re.IGNORECASE)
    for chunk in chunks:
        chunk = chunk.strip().strip('&')
        if not chunk:
            continue
        id_m = re.search(r'(?:^|[&\s;])ID\s*=\s*(\d+)', chunk, re.IGNORECASE)
        if not id_m:
            id_m = re.search(r'^ID\s*=\s*(\d+)', chunk, re.IGNORECASE)
        ret_m = re.search(r'(?:^|[&\s;])Return\s*=\s*(-?\d+)', chunk, re.IGNORECASE)
        if id_m and ret_m:
            results.append((int(id_m.group(1)), int(ret_m.group(1))))
    return results


def apply_devicecmd_acks(sb: Client, sn: Optional[str], acks: List[Tuple[int, int]]) -> None:
    """Update device_commands from device ACK. Always leave device response as OK upstream."""
    global _DEVICE_CMD_TRACKING_ENABLED
    for cmd_id, return_code in acks:
        try:
            if return_code == 0:
                payload: Dict[str, Any] = {'status': 'completed'}
                if _DEVICE_CMD_TRACKING_ENABLED:
                    # Clear sent_at so reclaim never touches completed rows.
                    payload['sent_at'] = None
                try:
                    sb.table('device_commands').update(payload).eq('id', cmd_id).execute()
                except APIError as err:
                    if _api_error_mentions_missing_column(err) and 'sent_at' in payload:
                        _DEVICE_CMD_TRACKING_ENABLED = False
                        sb.table('device_commands').update(
                            {'status': 'completed'}
                        ).eq('id', cmd_id).execute()
                    else:
                        raise
                print(
                    f'[iclock/devicecmd] ACK OK id={cmd_id} SN={sn} Return={return_code} → completed'
                )
                continue

            # Non-zero Return: retry if under cap and tracking enabled; else mark error.
            retries = 0
            if _DEVICE_CMD_TRACKING_ENABLED:
                try:
                    row_res = (
                        sb.table('device_commands')
                        .select('retry_count')
                        .eq('id', cmd_id)
                        .limit(1)
                        .execute()
                    )
                    rows = row_res.data or []
                    if rows:
                        retries = int(rows[0].get('retry_count') or 0)
                except APIError as err:
                    if _api_error_mentions_missing_column(err):
                        _DEVICE_CMD_TRACKING_ENABLED = False
                    else:
                        raise

            if _DEVICE_CMD_TRACKING_ENABLED and retries < MAX_COMMAND_RETRIES:
                sb.table('device_commands').update({
                    'status': 'pending',
                    'retry_count': retries + 1,
                    'sent_at': None,
                }).eq('id', cmd_id).execute()
                print(
                    f'[iclock/devicecmd] ACK FAIL id={cmd_id} SN={sn} Return={return_code} '
                    f'→ pending (retry {retries + 1}/{MAX_COMMAND_RETRIES})'
                )
            else:
                fail_payload: Dict[str, Any] = {'status': 'error'}
                if _DEVICE_CMD_TRACKING_ENABLED:
                    fail_payload['sent_at'] = None
                try:
                    sb.table('device_commands').update(fail_payload).eq('id', cmd_id).execute()
                except APIError as err:
                    if _api_error_mentions_missing_column(err):
                        _DEVICE_CMD_TRACKING_ENABLED = False
                        sb.table('device_commands').update(
                            {'status': 'error'}
                        ).eq('id', cmd_id).execute()
                    else:
                        raise
                print(
                    f'[iclock/devicecmd] ACK FAIL id={cmd_id} SN={sn} Return={return_code} → error'
                )
        except APIError as err:
            print(f'[iclock/devicecmd] update failed id={cmd_id}:', err)
        except Exception as err:
            print(f'[iclock/devicecmd] update exception id={cmd_id}:', err)


_CAPABILITY_PARAM_KEYS = (
    'pushver',
    'pushversion',
    'biophotofun',
    'biodatafun',
    'userpicurlfunon',
    'multibiodatasupport',
    'multibiophotosupport',
    'multibioversion',
    'maxmultibiodatacount',
    'maxmultibiophotocount',
)
_INFO_FIELD_LABELS = (
    'firmware',
    'users',
    'fingerprints',
    'attRecords',
    'ip',
    'fpVersion',
    'faceVersion',
    'faceTemplates',
    'supportFlags',  # position 1=fingerprint, 2=face, 3=user picture
)


def _redact_secrets(text: str) -> str:
    return re.sub(r'(authKey\s*=\s*)[^,&\s]+', r'\1<redacted>', text, flags=re.IGNORECASE)


def log_device_capabilities(source: str) -> None:
    """Log-only: what the device reports about itself (push version, photo/face support).

    Fires only on requests that carry registration data (options=all, pushver, INFO),
    so normal polls stay quiet. Never changes the response or raises.
    """
    try:
        args = request.args
        lowered = {k.lower(): v for k, v in args.items()}
        if not ({'options', 'pushver', 'info'} & set(lowered)):
            return
        sn = args.get('SN')
        print(f'[iclock/capabilities] {source} SN={sn!r} query args:', dict(args))

        caps = {k: lowered[k] for k in _CAPABILITY_PARAM_KEYS if k in lowered}
        if caps:
            print(f'[iclock/capabilities] SN={sn!r} photo/face params:', caps)

        info = lowered.get('info')
        if info:
            parts = [p.strip() for p in info.split(',')]
            parsed = dict(zip(_INFO_FIELD_LABELS, parts))
            print(f'[iclock/capabilities] SN={sn!r} INFO parsed:', parsed)
    except Exception as err:
        print('[iclock/capabilities] logging failed:', err)


def handle_iclock_cdata_get() -> Response:
    sn = request.args.get('SN')
    log_device_capabilities('GET')

    sb = get_supabase()
    if sn and sb:
        try:
            res = (
                sb.table('gym_devices')
                .update({
                    'status': 'online',
                    'last_ping_at': datetime.now(timezone.utc).isoformat(),
                })
                .eq('serial_number', sn)
                .execute()
            )
            data = res.data or []
            if not data:
                print(
                    f'[iclock/cdata GET] no gym_devices row matched serial_number={sn!r} (update skipped)'
                )
        except APIError as update_err:
            print('[iclock/cdata GET] gym_devices update error:', update_err)

        # Reclaim unacked sends for this SN only (requires sent_at migration).
        reclaim_stale_sent_commands(sb, sn)

        # Pending commands for this machine (by id). Biodata rows wait BIODATA_COMMAND_SEND_DELAY_SEC
        # after created_at so non-biodata commands (e.g. update user) ahead in the queue go first.
        try:
            cmd_res = (
                sb.table('device_commands')
                .select('*')
                .eq('device_sn', sn)
                .eq('status', 'pending')
                .order('id', desc=False)
                .limit(100)
                .execute()
            )
            cmd_rows = cmd_res.data or []
            now_utc = datetime.now(timezone.utc)
            command = None
            for row in cmd_rows:
                if _device_command_ready_to_send(row, now_utc):
                    command = row
                    break
            if command:
                formatted_command = f"C:{command['id']}:{command['command_string']}\n"
                print(f'>>> SENDING COMMAND TO {sn}:', formatted_command.strip())
                _mark_device_command_sent(sb, int(command['id']))
                return text_response(formatted_command)
        except APIError as cmd_err:
            print('[iclock/cdata GET] device_commands error:', cmd_err)
        except Exception as cmd_ex:
            print('[iclock/cdata GET] device_commands exception:', cmd_ex)

    return text_response('OK')


def _attendance_dedupe_key(log: Dict[str, Any]) -> tuple:
    """(gym_id, device_id, person): user_id, else profile_gym_id, else staff_id, else essl_id."""
    gym_id = log.get('gym_id')
    device_id = log.get('device_id')
    uid = log.get('user_id')
    if uid is not None and str(uid).strip():
        person: tuple = ('user', str(uid))
    else:
        pgid = log.get('profile_gym_id')
        if pgid is not None and str(pgid).strip():
            person = ('profile', str(pgid))
        else:
            sid = log.get('staff_id')
            if sid is not None and str(sid).strip():
                person = ('staff', str(sid))
            else:
                eid = (log.get('essl_id') or '').strip() or f'__no_id_{uuid.uuid4()}'
                person = ('essl', eid)
    return (gym_id, device_id, person)


def dedupe_attendance_logs(logs_to_insert: list, window_ms: int = 10_000) -> list:
    grouped: dict = {}
    for log in logs_to_insert:
        key = _attendance_dedupe_key(log)
        grouped.setdefault(key, []).append(log)

    result: list = []
    for dedupe_key, punches in grouped.items():
        _gym, _dev, person = dedupe_key
        if len(punches) == 1:
            result.extend(punches)
            continue
        if person[0] == 'essl' and str(person[1]).startswith('__no_id_'):
            result.extend(punches)
            continue

        punches.sort(
            key=lambda r: datetime.fromisoformat(r['punch_time'].replace('Z', '+00:00')).timestamp()
        )
        cluster_latest = punches[0]
        for i in range(1, len(punches)):
            gap_ms = (
                datetime.fromisoformat(punches[i]['punch_time'].replace('Z', '+00:00')).timestamp()
                - datetime.fromisoformat(cluster_latest['punch_time'].replace('Z', '+00:00')).timestamp()
            ) * 1000
            if gap_ms <= window_ms:
                cluster_latest = punches[i]
            else:
                result.append(cluster_latest)
                cluster_latest = punches[i]
        result.append(cluster_latest)
    return result


ATTLOG_DEDUPE_WINDOW_SECONDS = 10


def _attendance_row_for_rpc(row: Dict[str, Any]) -> Dict[str, Any]:
    """JSON-serializable payload for insert_attendance_logs_deduped_batch (Supabase RPC)."""
    uid = row.get('user_id')
    pgid = row.get('profile_gym_id')
    sid = row.get('staff_id')
    return {
        'gym_id': str(row['gym_id']),
        'device_id': str(row['device_id']),
        'user_id': str(uid) if uid is not None and str(uid).strip() else None,
        'profile_gym_id': str(pgid) if pgid is not None and str(pgid).strip() else None,
        'staff_id': str(sid) if sid is not None and str(sid).strip() else None,
        'essl_id': row.get('essl_id'),
        'punch_time': row['punch_time'],
        'punch_type': row['punch_type'],
        'verify_method': row['verify_method'],
        'raw_status': row['raw_status'],
        'raw_verify_type': row['raw_verify_type'],
        'is_manual_entry': bool(row.get('is_manual_entry', False)),
    }


def handle_iclock_cdata_post() -> Response:
    sn = request.args.get('SN')
    table = request.args.get('table')
    raw_data = request.get_data(as_text=True)

    raw_preview = (
        raw_data[:400]
        .replace('\t', '\\t')
        .replace('\r', '\\r')
        .replace('\n', '\\n')
    )
    print('[iclock/cdata POST] incoming', {
        'sn': sn,
        'table': table,
        # Security-PUSH dialect uploads use table=tabledata&tablename=biodata|biophoto|userpic
        'tablename': request.args.get('tablename'),
        'bodyLength': len(raw_data),
        'bodyPreview': raw_preview,
        'hasTabDelimiters': '\t' in raw_data,
    })

    if not sn:
        print('[iclock/cdata POST] missing SN query param; returning OK without processing')
        return text_response('OK')

    sb = get_supabase()

    # ---------------------------------------------------------
    # HANDLE ATTENDANCE LOGS (ATTLOG)
    # ---------------------------------------------------------
    if table == 'ATTLOG':
        if not sb:
            print('[iclock/cdata ATTLOG] Supabase not configured; skipping DB work')
        else:
            try:
                res = (
                    sb.table('gym_devices')
                    .select('id, gym_id')
                    .eq('serial_number', sn)
                    .execute()
                )
                rows = res.data or []
                if len(rows) != 1:
                    print('[iclock/cdata ATTLOG] device lookup failed', {
                        'sn': sn,
                        'rowCount': len(rows),
                    })
                    return text_response('OK')
                device = rows[0]

                print('[iclock/cdata ATTLOG] device resolved', {
                    'deviceId': device['id'],
                    'gymId': device['gym_id'],
                })

                lines = raw_data.split('\n')
                parsed_punches: List[Dict[str, Any]] = []
                essl_ids_to_lookup: Set[str] = set()

                print('[iclock/cdata ATTLOG] split lines', {
                    'lineCount': len(lines),
                    'nonEmptyLines': len([l for l in lines if l.strip()]),
                })

                for line in lines:
                    line = line.rstrip('\r')
                    if not line.strip():
                        continue
                    parts = line.split('\t')
                    essl_id_raw = parts[0] if len(parts) > 0 else ''
                    timestamp = parts[1] if len(parts) > 1 else None
                    status_s = parts[2] if len(parts) > 2 else '0'
                    verify_s = parts[3] if len(parts) > 3 else '0'
                    essl_id = (essl_id_raw or '').strip()

                    if len(parts) < 4:
                        print(
                            '[iclock/cdata ATTLOG] line has wrong field count (need tab-separated esslId, time, status, verify)',
                            {
                                'fieldCount': len(parts),
                                'preview': line[:120].replace('\t', '\\t'),
                                'hint': "If you used spaces in curl, switch to $'...\\t...\\t...'",
                            },
                        )

                    try:
                        status = int(status_s, 10)
                    except ValueError:
                        status = 0
                    try:
                        verify_type = int(verify_s, 10)
                    except ValueError:
                        verify_type = 0

                    parsed_punches.append({
                        'esslId': essl_id,
                        'timestamp': timestamp,
                        'status': status,
                        'verifyType': verify_type,
                    })
                    if essl_id:
                        essl_ids_to_lookup.add(essl_id)

                print('[iclock/cdata ATTLOG] parsed punches', {
                    'count': len(parsed_punches),
                    'esslIds': list(essl_ids_to_lookup),
                    'sample': parsed_punches[0] if parsed_punches else None,
                })

                essl_id_list = list(essl_ids_to_lookup)
                users_info, bio_error = fetch_essl_biometrics_for_pins(
                    sb, device['gym_id'], essl_id_list
                )

                if bio_error:
                    print('[iclock/cdata ATTLOG] essl_biometrics lookup error:', bio_error)
                else:
                    print('[iclock/cdata ATTLOG] essl_biometrics matches', {
                        'requested': len(essl_ids_to_lookup),
                        'matchedRows': len(users_info or []),
                    })

                bio_by_essl_id: Dict[str, Dict[str, Optional[str]]] = {}
                if users_info:
                    for u in users_info:
                        key = str(u.get('essl_id', '')).strip()
                        if key in bio_by_essl_id:
                            print('[iclock/cdata ATTLOG] duplicate essl_id in essl_biometrics for gym', {
                                'gymId': device['gym_id'],
                                'essl_id': key,
                            })
                        bio_by_essl_id[key] = {
                            'user_id': u.get('user_id'),
                            'profile_gym_id': u.get('profile_gym_id'),
                            'staff_id': u.get('staff_id'),
                        }

                logs_to_insert: List[Dict[str, Any]] = []
                skipped_no_profile = 0
                for punch in parsed_punches:
                    punch_time = punch_timestamp_to_iso(punch.get('timestamp'))
                    eid = (punch.get('esslId') or '').strip()
                    resolved = bio_by_essl_id.get(eid) if eid else None
                    r = resolved or {}
                    # Persist when essl_biometrics maps to member or staff
                    if not (r.get('user_id') or r.get('profile_gym_id') or r.get('staff_id')):
                        skipped_no_profile += 1
                        continue
                    logs_to_insert.append({
                        'gym_id': device['gym_id'],
                        'device_id': device['id'],
                        'user_id': r.get('user_id'),
                        'profile_gym_id': r.get('profile_gym_id'),
                        'staff_id': r.get('staff_id'),
                        'essl_id': eid or None,
                        'punch_time': punch_time,
                        'punch_type': get_punch_type(punch['status']),
                        'verify_method': get_verify_method(punch['verifyType']),
                        'raw_status': punch['status'],
                        'raw_verify_type': punch['verifyType'],
                        'is_manual_entry': False,
                    })

                if skipped_no_profile > 0:
                    print('[iclock/cdata ATTLOG] skipped punches (no user_id, profile_gym_id, or staff_id)', {
                        'skippedNoProfile': skipped_no_profile,
                    })

                before_time_filter = len(logs_to_insert)
                logs_to_insert = [r for r in logs_to_insert if r.get('punch_time')]
                skipped_bad_time = before_time_filter - len(logs_to_insert)
                if skipped_bad_time > 0:
                    print('[iclock/cdata ATTLOG] skipped rows with invalid punch_time', {
                        'skippedBadTime': skipped_bad_time,
                    })

                deduplicated = dedupe_attendance_logs(
                    logs_to_insert, window_ms=ATTLOG_DEDUPE_WINDOW_SECONDS * 1000
                )
                dedup_skipped = len(logs_to_insert) - len(deduplicated)
                if dedup_skipped > 0:
                    print(
                        f'[iclock/cdata ATTLOG] deduped {dedup_skipped} punch(es) '
                        f'(same gym/device/person within 10s → kept latest only)'
                    )

                print('[iclock/cdata ATTLOG] rows after in-request dedupe', {
                    'count': len(deduplicated),
                    'sampleRow': deduplicated[0] if deduplicated else None,
                })

                if deduplicated:
                    try:
                        p_rows = [_attendance_row_for_rpc(r) for r in deduplicated]
                        rpc_res = sb.rpc(
                            'insert_attendance_logs_deduped_batch',
                            {'p_rows': p_rows},
                        ).execute()
                        stats = rpc_res.data
                        if isinstance(stats, list) and stats:
                            stats = stats[0]
                        if not isinstance(stats, dict):
                            stats = {}
                        if stats.get('error'):
                            print('[iclock/cdata ATTLOG] insert_attendance_logs_deduped_batch:', stats)
                        else:
                            print('[iclock/cdata ATTLOG] insert_attendance_logs_deduped_batch ok', {
                                'inserted': stats.get('inserted'),
                                'skipped': stats.get('skipped'),
                                'gymId': device['gym_id'],
                                'note': 'skipped = duplicate in DB within ±10s (atomic per row)',
                            })
                    except APIError as insert_error:
                        print('[iclock/cdata ATTLOG] RPC insert_attendance_logs_deduped_batch failed:', insert_error)
                else:
                    print('[iclock/cdata ATTLOG] no rows to insert (empty or unparsed body)')

            except Exception as err:
                print('[iclock/cdata ATTLOG] exception:', err)

    # ---------------------------------------------------------
    # BIOMETRIC TEMPLATES (FINGERTMP / FPINFO / FACE / BIODATA)
    # ---------------------------------------------------------
    elif table in ('FINGERTMP', 'FPINFO', 'FACE', 'BIODATA'):
        if not sb:
            print(f'[iclock/cdata {table}] Supabase not configured; skipping DB work')
        else:
            try:
                res = (
                    sb.table('gym_devices')
                    .select('gym_id')
                    .eq('serial_number', sn)
                    .execute()
                )
                drows = res.data or []
                if len(drows) != 1:
                    print(f'[iclock/cdata {table}] unknown device SN, cannot save biometrics', {
                        'sn': sn,
                        'rowCount': len(drows),
                    })
                    return text_response('OK')
                dev = drows[0]

                lines = raw_data.split('\n')
                biometrics_to_insert: List[Dict[str, Any]] = []

                for line in lines:
                    line = line.rstrip('\r')
                    if not line.strip():
                        continue
                    line = preprocess_biometric_iclock_line(table, line)
                    if not line.strip():
                        continue
                    bio_obj = parse_iclock_kv_line(line)

                    if bio_obj.get('PIN') and bio_obj.get('TMP'):
                        pin = bio_obj['PIN'].strip()
                        biodata_type = 0
                        if table == 'FACE':
                            biometric_type = 'FACE'
                        elif table == 'BIODATA':
                            try:
                                biodata_type = int(bio_obj.get('TYPE') or '0', 10)
                            except ValueError:
                                biodata_type = 0
                            biometric_type = zk_push_biodata_type_to_biometric_type(
                                biodata_type
                            )
                        else:
                            biometric_type = 'FINGERPRINT'
                        fid_raw = bio_obj.get('FID') or bio_obj.get('INDEX') or '0'
                        try:
                            fid = int(fid_raw, 10)
                        except ValueError:
                            fid = 0
                        try:
                            size = int(bio_obj.get('SIZE') or '0', 10)
                        except ValueError:
                            size = 0
                        if size == 0 and bio_obj.get('TMP'):
                            size = len(bio_obj['TMP'])
                        try:
                            valid = int(bio_obj.get('VALID') or '1', 10)
                        except ValueError:
                            valid = 1
                        entry: Dict[str, Any] = {
                            'gym_id': dev['gym_id'],
                            'essl_id': pin,
                            'biometric_type': biometric_type,
                            'fid': fid,
                            'size': size,
                            'valid': valid,
                            'tmp': bio_obj['TMP'],
                            'user_id': None,
                            'essl_enabled': True,
                        }
                        if table == 'BIODATA':
                            entry['type'] = biodata_type
                            entry['major_ver'] = parse_iclock_int_field(
                                bio_obj, 'MAJORVER'
                            )
                            entry['minor_ver'] = parse_iclock_int_field(
                                bio_obj, 'MINORVER'
                            )
                            entry['format'] = parse_iclock_int_field(bio_obj, 'FORMAT')
                        biometrics_to_insert.append(entry)

                if biometrics_to_insert:
                    try:
                        save_essl_biometric_templates(
                            sb, dev['gym_id'], table, biometrics_to_insert
                        )
                    except APIError as insert_error:
                        print(f'[iclock/cdata {table}] upsert failed:', insert_error)
            except Exception as err:
                print(f'[iclock/cdata {table}] exception:', err)

    # ---------------------------------------------------------
    # USER PROFILES (USERINFO)
    # ---------------------------------------------------------
    elif table == 'USERINFO':
        print(f'[iclock/cdata POST] USERINFO bulk sync, bodyLength={len(raw_data)}')
    elif table == 'OPERLOG':
        print(f'[iclock/cdata POST] OPERLOG, sn={sn!r}, bodyLength={len(raw_data)}')
        if not sb:
            print('[iclock/cdata OPERLOG] Supabase not configured; skipping DB work')
            return text_response('OK')
        try:
            res = (
                sb.table('gym_devices')
                .select('gym_id')
                .eq('serial_number', sn)
                .execute()
            )
            drows = res.data or []
            if len(drows) != 1:
                print('[iclock/cdata OPERLOG] unknown device SN, cannot save FP', {
                    'sn': sn,
                    'rowCount': len(drows),
                })
                return text_response('OK')
            gym_id = drows[0]['gym_id']

            biometrics_to_insert: List[Dict[str, Any]] = []
            for line in raw_data.split('\n'):
                line = line.rstrip('\r')
                if not line.strip():
                    continue
                fp_line = preprocess_operlog_fp_line(line)
                if fp_line is None:
                    continue
                bio_obj = parse_iclock_kv_line(fp_line)
                if not (bio_obj.get('PIN') and bio_obj.get('TMP')):
                    continue
                pin = bio_obj['PIN'].strip()
                fid_raw = bio_obj.get('FID') or bio_obj.get('INDEX') or '0'
                try:
                    fid = int(fid_raw, 10)
                except ValueError:
                    fid = 0
                try:
                    size = int(bio_obj.get('SIZE') or '0', 10)
                except ValueError:
                    size = 0
                if size == 0 and bio_obj.get('TMP'):
                    size = len(bio_obj['TMP'])
                try:
                    valid = int(bio_obj.get('VALID') or '1', 10)
                except ValueError:
                    valid = 1
                # OPERLOG FP has no Type/MajorVer; use VX10 fingerprint biodata defaults.
                biometrics_to_insert.append({
                    'gym_id': gym_id,
                    'essl_id': pin,
                    'biometric_type': 'FINGERPRINT',
                    'fid': fid,
                    'size': size,
                    'valid': valid,
                    'tmp': bio_obj['TMP'],
                    'user_id': None,
                    'essl_enabled': True,
                    'type': FP_BIODATA_TYPE,
                    'major_ver': FP_BIODATA_MAJOR_VER,
                    'minor_ver': FP_BIODATA_MINOR_VER,
                    'format': FP_BIODATA_FORMAT,
                })

            if biometrics_to_insert:
                try:
                    saved = save_essl_biometric_templates(
                        sb, gym_id, 'OPERLOG', biometrics_to_insert
                    )
                    if saved:
                        queue_fingerprint_fingertmp_updates(
                            sb, gym_id, sn, saved
                        )
                except APIError as insert_error:
                    print('[iclock/cdata OPERLOG] upsert failed:', insert_error)
            else:
                print('[iclock/cdata OPERLOG] no FP PIN/TMP lines to save')
        except Exception as err:
            print('[iclock/cdata OPERLOG] exception:', err)
        return text_response('OK')
    else:
        print('[iclock/cdata POST] unhandled or missing table param', {
            'table': table,
            'sn': sn,
            'bodyLength': len(raw_data),
        })

    return text_response('OK1')


@app.route('/health', methods=['GET'])
def health():
    """Render health check only. Does not touch Supabase or device state."""
    return text_response('OK')


@app.route('/iclock/cdata', methods=['GET', 'POST'], strict_slashes=False)
@app.route('/iclock/cdata.aspx', methods=['GET', 'POST'], strict_slashes=False)
def iclock_cdata():
    if request.method == 'GET':
        return handle_iclock_cdata_get()
    return handle_iclock_cdata_post()


@app.route('/iclock/getrequest', methods=['GET'], strict_slashes=False)
@app.route('/iclock/getrequest.aspx', methods=['GET'], strict_slashes=False)
def iclock_getrequest():
    return handle_iclock_cdata_get()


@app.route('/iclock/registry', methods=['POST'], strict_slashes=False)
def iclock_registry():
    """Log-only. Security-PUSH devices POST their capabilities here (BioPhotoFun etc.).

    Still answers 404 exactly like the unmatched route did before, so device behaviour
    is unchanged; this only records what the device sent.
    """
    sn = request.args.get('SN')
    body = request.get_data(as_text=True) or ''
    print(
        f'[iclock/registry] SN={sn!r} bodyLength={len(body)} body:',
        _redact_secrets(body[:3000]).replace('\r', '\\r').replace('\n', '\\n'),
    )
    return Response('Not Found', status=404, mimetype='text/plain')


@app.route('/iclock/devicecmd', methods=['POST'], strict_slashes=False)
@app.route('/iclock/devicecmd.aspx', methods=['POST'], strict_slashes=False)
def iclock_devicecmd():
    """Device posts command execution results; parse ACK then always reply OK."""
    sn = request.args.get('SN')
    raw_data = request.get_data(as_text=True) or ''
    raw_preview = (
        raw_data[:400]
        .replace('\t', '\\t')
        .replace('\r', '\\r')
        .replace('\n', '\\n')
    )
    if len(raw_data) > 400:
        raw_preview = f'{raw_preview}...'
    print(f'DEVICE CMD RESPONSE [{sn}]:', raw_preview)

    acks = parse_devicecmd_acks(raw_data)
    if acks:
        print(f'[iclock/devicecmd] parsed {len(acks)} ACK(s) for SN={sn}: {acks}')
        sb = get_supabase()
        if sb:
            apply_devicecmd_acks(sb, sn, acks)
    else:
        print(f'[iclock/devicecmd] no parseable ID/Return ACK for SN={sn}')

    # Always OK so the device does not stop posting results.
    return text_response('OK')


if __name__ == '__main__':
    # Render provides the port automatically via the PORT environment variable
    port = int(os.environ.get('PORT', 10000))
    print(f'🚀 iclock/cdata service on port {port}...')
    app.run(host='0.0.0.0', port=port)
