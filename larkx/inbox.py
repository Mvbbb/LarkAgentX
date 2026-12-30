"""只读收件箱导出：给本地消费者（project-follow 等）提供归一化消息。

通道层只负责通用事实：消息内容、上下文、@我/@所有人、群是否免打扰、发送者是否机器人。
业务判定（项目/TODO/是否通知）由消费方负责。
"""
import json
import re
from datetime import datetime, timezone

from sqlalchemy import and_, func, or_

from . import accounts
from .auth import LarkAuth
from .client import LarkClient
from .storage import Storage
from .storage.models import Chat, Message

CHAT_TYPE_NAMES = {1: 'p2p', 2: 'group', 3: 'topic_group'}
TEXT_MSG_TYPES = (2, 4)     # POST / TEXT
NOISE_CTX_TYPES = (6, 14)   # SYSTEM / CARD
_AT_BOUNDARY = r'(?=$|[\s\u3000,，.。!！?？:：;；、)）】\]>])'


def _clean_text(value) -> str:
    text = str(value or '').replace('\r\n', '\n')
    return ' '.join(text.split()).strip()


def _mention_flags(row: Message, self_id: str, self_name: str) -> tuple:
    """返回 (at_me, at_all)。优先用解码期持久化的 `_at_me`/`_mentions`，兼容旧记录按带词边界姓名匹配。"""
    content = row.content or ''
    raw_data = row.content_data or ''
    if raw_data:
        try:
            data = json.loads(raw_data)
        except Exception:
            data = None
        if isinstance(data, dict):
            mentions = data.get('_mentions')
            at_all = False
            if isinstance(mentions, list):
                at_all = any(isinstance(m, dict) and str(m.get('user_id') or '').lower() == 'all' for m in mentions)
                if data.get('_at_me'):
                    return True, at_all
                if self_id and any(isinstance(m, dict) and str(m.get('user_id') or '') == self_id for m in mentions):
                    return True, at_all
                if any(isinstance(m, dict) and m.get('user_id') for m in mentions):
                    return False, at_all
            elif data.get('_at_me'):
                return True, False
    at_all = bool(re.search(rf'@(?:所有人|All){_AT_BOUNDARY}', content, re.I))
    at_me = bool(self_name and re.search(rf'@{re.escape(self_name)}{_AT_BOUNDARY}', content))
    return at_me, at_all


def _context(session, row: Message, limit: int = 3) -> list:
    anchor = row.anchor or ''
    rows = (session.query(Message)
            .filter(Message.chat_id == row.chat_id, func.coalesce(Message.anchor, '') == anchor,
                    ~Message.msg_type.in_(NOISE_CTX_TYPES),
                    or_(Message.create_time < row.create_time,
                        and_(Message.create_time == row.create_time, Message.id < row.id)))
            .order_by(Message.create_time.desc(), Message.id.desc()).limit(limit).all())
    out = []
    for prev in reversed(rows):
        text = _clean_text(prev.content)
        if not text:
            continue
        out.append({
            'sender': prev.sender_name or prev.sender_id or '',
            'direction': 'out' if (prev.direction or '') == 'out' else 'in',
            'time': datetime.fromtimestamp(int(prev.create_time or 0), tz=timezone.utc).isoformat() if prev.create_time else '',
            'content': text[:240],
        })
    return out


def _enrich(msgs: list, account_id: str) -> tuple:
    """通过 LarkAgentX 账号会话补齐群免打扰和机器人标记；返回 (warnings, enrich_ok)。"""
    warnings = []
    group_ids = sorted({str(m['chat_id']) for m in msgs if m['chat_type'] in (2, 3)})
    sender_ids = sorted({str(m['sender_id']) for m in msgs if m.get('sender_id')})
    if not group_ids and not sender_ids:
        return warnings, True
    client = None
    try:
        client = LarkClient(LarkAuth(account_id))
    except Exception as e:
        return [f'enrich skipped: {e}'], False
    enrich_ok = True
    try:
        if group_ids:
            settings = {}
            for i in range(0, len(group_ids), 20):
                chunk = group_ids[i:i + 20]
                resp = client.api('chats.PullChatsByIdsRequest', {'chatIds': chunk}) or {}
                for cid, info in (resp.get('chats') or {}).items():
                    if not isinstance(info, dict):
                        continue
                    user_setting = info.get('userSetting') if isinstance(info.get('userSetting'), dict) else {}
                    is_remind = user_setting.get('isRemind', info.get('isRemind'))
                    name = str(info.get('name') or '')
                    entry = {
                        'chat_muted': is_remind is False,
                        'chat_mute_at_all': bool(user_setting.get('isMuteAtAll', False)),
                    }
                    if name:
                        entry['chat_name'] = name
                    settings[str(cid)] = entry
            for m in msgs:
                if str(m['chat_id']) in settings:
                    m.update(settings[str(m['chat_id'])])
        if sender_ids:
            bots = {}
            chatter_names = {}
            for i in range(0, len(sender_ids), 50):
                chunk = sender_ids[i:i + 50]
                resp = client.api('chatters.PullChattersByIdsRequest', {'chatterIds': chunk}) or {}
                for uid, info in (resp.get('chatters') or {}).items():
                    if isinstance(info, dict):
                        bots[str(uid)] = info.get('type') in (2, 3, 'BOT', 'AI')
                        cname = str(info.get('localizedName') or info.get('name') or '')
                        if cname:
                            chatter_names[str(uid)] = cname
            for m in msgs:
                sid = str(m.get('sender_id') or '')
                if sid in bots:
                    m['sender_is_bot'] = bots[sid]
                if sid in chatter_names:
                    if not m.get('sender_name'):
                        m['sender_name'] = chatter_names[sid]
                    if m.get('chat_type') == 1 and not m.get('chat_name'):
                        m['chat_name'] = chatter_names[sid]
    except Exception as e:
        warnings.append(f'enrich partial: {e}')
        enrich_ok = False
    finally:
        try:
            client.close()
        except Exception:
            pass
    return warnings, enrich_ok


def export_inbox(account_id: str = None, *, after_id: int = 0, limit: int = 200,
                 since_ts: int = None, baseline: bool = False, enrich: bool = True,
                 all_types: bool = False) -> dict:
    account_id = accounts.normalize(account_id)
    st = Storage(account_id=account_id)
    session = st.Session()
    try:
        latest_row_id = int(session.query(func.max(Message.id)).scalar() or 0)
        if baseline:
            return {'ok': True, 'account': account_id, 'baseline': True, 'latest_row_id': latest_row_id,
                    'next_after_id': latest_row_id, 'has_more': False, 'enrich_ok': True,
                    'messages': [], 'warnings': []}
        q = session.query(Message).filter(
            Message.id > int(after_id),
            Message.id <= latest_row_id,
            Message.direction == 'in',
        )
        if not all_types:
            q = q.filter(Message.msg_type.in_(TEXT_MSG_TYPES))
        if since_ts:
            q = q.filter(Message.create_time >= int(since_ts))
        eff_limit = max(1, int(limit))
        rows = q.order_by(Message.id.asc()).limit(eff_limit + 1).all()
        has_more = len(rows) > eff_limit
        rows = rows[:eff_limit]
        chat_names = {str(c.chat_id): c.name or '' for c in session.query(Chat).all()}
        meta = accounts.read_meta(account_id)
        profile = meta.get('profile') if isinstance(meta.get('profile'), dict) else {}
        self_name = str(profile.get('name') or meta.get('name') or '')
        try:
            self_id = str(LarkAuth(account_id).user_id or '')
        except Exception:
            self_id = ''
        msgs = []
        for row in rows:
            chat_type = int(row.chat_type or 0)
            ctime = int(row.create_time or 0)
            at_me, at_all = _mention_flags(row, self_id, self_name)
            msgs.append({
                'row_id': int(row.id),
                'message_id': str(row.msg_id or ''),
                'chat_id': str(row.chat_id or ''),
                'chat_name': str(row.chat_name or chat_names.get(str(row.chat_id), '') or ''),
                'chat_type': chat_type,
                'chat_type_name': CHAT_TYPE_NAMES.get(chat_type, str(chat_type)),
                'scope': str(row.scope or 'chat'),
                'anchor': str(row.anchor or ''),
                'sender_id': str(row.sender_id or ''),
                'sender_name': str(row.sender_name or ''),
                'direction': str(row.direction or 'in'),
                'msg_type': int(row.msg_type or 0),
                'msg_type_name': str(row.msg_type_name or ''),
                'content': str(row.content or ''),
                'position': int(row.position or 0),
                'create_time': ctime,
                'create_time_utc': datetime.fromtimestamp(ctime, tz=timezone.utc).isoformat() if ctime else '',
                'at_me': at_me,
                'at_all': at_all,
                'chat_muted': False if chat_type == 1 else None,
                'chat_mute_at_all': False,
                'sender_is_bot': None,
                'context': _context(session, row),
            })
    finally:
        session.close()
    warnings, enrich_ok = _enrich(msgs, account_id) if enrich and msgs else ([], True)
    next_after_id = int(rows[-1].id) if has_more else max(int(after_id), latest_row_id)
    return {
        'ok': True,
        'account': account_id,
        'baseline': False,
        'after_id': int(after_id),
        'latest_row_id': latest_row_id,
        'next_after_id': next_after_id,
        'has_more': has_more,
        'enrich_ok': enrich_ok,
        'messages': msgs,
        'warnings': warnings,
    }
