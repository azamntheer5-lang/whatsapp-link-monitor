#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Private phone capture with a durable, channel-only publishing outbox.

This module is intentionally independent from the academic request filter. It
handles only new incoming private messages received by an already-connected
user account. When a phone arrives, it reads both directions of the same
private conversation and keeps its first five text messages as context. It
never publishes to bot PM or to the existing requests channel.
"""

import asyncio
import hashlib
import json
import logging
from collections import deque
import os
import re
import time
import unicodedata
from typing import Any, Dict, Optional, Tuple

import aiohttp
import aiosqlite


_PHONE_CANDIDATE_RE = re.compile(
    r'(?<![0-9\u0660-\u0669\u06f0-\u06f9+])'
    r'\+?[0-9\u0660-\u0669\u06f0-\u06f9]'
    r'(?:[0-9\u0660-\u0669\u06f0-\u06f9()\-\s]{6,24}'
    r'[0-9\u0660-\u0669\u06f0-\u06f9])'
    r'(?![0-9\u0660-\u0669\u06f0-\u06f9])'
)


def _latin_digits(value: Any) -> str:
    out = []
    for ch in str(value or ''):
        if unicodedata.category(ch) == 'Nd':
            try:
                out.append(str(unicodedata.digit(ch)))
            except (TypeError, ValueError):
                pass
        else:
            out.append(ch)
    return ''.join(out)


def normalize_phone(value: Any) -> str:
    """Return a compact phone string, or '' when it is not plausible."""
    text = _latin_digits(value).strip()
    if not text:
        return ''
    plus = text.lstrip().startswith('+')
    digits = re.sub(r'\D', '', text)
    if not 8 <= len(digits) <= 15:
        return ''
    return ('+' if plus else '') + digits


def whatsapp_number(value: Any) -> str:
    """Return digits suitable for wa.me, including observed local formats."""
    digits = re.sub(r'\D', '', _latin_digits(value))
    if digits.startswith('00'):
        digits = digits[2:]
    # الصيغ المحلية السعودية الظاهرة في القناة: 05xxxxxxxx و5xxxxxxxx.
    if len(digits) == 10 and digits.startswith('05'):
        return '966' + digits[1:]
    if len(digits) == 9 and digits.startswith('5'):
        return '966' + digits
    # الصيغة اليمنية المحلية الظاهرة: 7xxxxxxxx.
    if len(digits) == 9 and digits.startswith('7'):
        return '967' + digits
    return digits


def extract_phone_text(value: Any) -> str:
    text = _latin_digits(value)
    for match in _PHONE_CANDIDATE_RE.finditer(text):
        phone = normalize_phone(match.group(0))
        if phone:
            return phone
    return ''


def extract_event_phone(event: Any) -> str:
    """Extract the first phone from a contact or text message."""
    try:
        message = getattr(event, 'message', None)
        contact = getattr(message, 'contact', None)
        media = getattr(message, 'media', None)
        contact_phone = (
            getattr(contact, 'phone_number', '')
            or getattr(media, 'phone_number', '')
        )
        phone = normalize_phone(contact_phone)
        if phone:
            return phone
    except Exception:
        pass
    try:
        return extract_phone_text(getattr(event, 'raw_text', '') or '')
    except Exception:
        return ''


_ACADEMIC_OBJECT_RE = re.compile(
    r'(?:بحث|بحوث|ابحاث|تقرير|تقارير|عرض|عروض|بور\s*بوينت|'
    r'power\s*point|ppt|برزنتيشن|برزنت|سكليف|سكاليف|عذر|اعذار|'
    r'اجازه\s+مرضيه|ملخص|ملخصات|تلخيص|واجب|واجبات|تكليف|تكاليف|'
    r'مشروع|مشاريع|ملصق|سكراتش|استبيان|استبانه|اختبار|امتحان|'
    r'كويز|محاضره|محاضرات|تفريغ|سيره\s+ذاتيه|سيرة\s+ذاتية|cv|'
    r'جدول|مذاكره|مقال|ترجمه|اطروحه|رسالة\s+ماجستير|دكتوراه|'
    r'assignment|homework|project|research|presentation|essay)',
    re.IGNORECASE,
)
_REQUESTER_RE = re.compile(
    r'(?:ابي|ابغي|ابغا|اريد|احتاج|محتاج|محتاجه|مطلوب|نبي|نحتاج|'
    r'بدي|عايز|عاوز|ودي|بغيت|تكفون|ممكن\s+احد|'
    r'مين|من\s+(?:يسوي|تسوي|يقدر|تقدر|عنده|عندها|يلخص|يكتب|يحل|'
    r'يفرغ|يراجع|يظبط|يضبط)|'
    r'احد\s+(?:يسوي|تسوي|يقدر|تقدر|عنده|عندها|يلخص|يكتب|يحل|'
    r'يفرغ|يراجع|يظبط|يضبط)|تعرفون\s+احد|'
    r'فيه\s+احد|في\s+احد)',
    re.IGNORECASE,
)
_PROVIDER_RE = re.compile(
    r'(?:لدينا|كادر|فريق|خدماتنا|نقدم|نوفر|ضمان|مكتب|مؤسسه|'
    r'مركز|للتواصل|اسعارنا|عروضنا|خصم|استقبل|استلم|اعلان|'
    r'حل\s+جميع\s+المواد)',
    re.IGNORECASE,
)
_ARABIC_DIACRITICS_RE = re.compile(r'[\u0617-\u061a\u064b-\u0652\u0670]')


def _normalized_arabic_text(value: Any) -> str:
    text = _ARABIC_DIACRITICS_RE.sub('', str(value or ''))
    return (text.replace('أ', 'ا').replace('إ', 'ا').replace('آ', 'ا')
            .replace('ى', 'ي'))


def is_request_candidate(value: Any) -> bool:
    """Broad academic request text, excluding provider ads and plain chatter."""
    text = str(value or '').strip()
    if not text or len(text) > 2000:
        return False
    text = _normalized_arabic_text(text)
    if _PROVIDER_RE.search(text):
        return False
    if re.search(r'(?:https?://|t\.me/|wa\.me/)', text, re.I):
        return False
    return bool(_ACADEMIC_OBJECT_RE.search(text)
                and _REQUESTER_RE.search(text))


def is_private_topic(value: Any) -> bool:
    """Find an academic topic in either party's wording, including offers.

    Unlike the group-request classifier, this deliberately needs no requester
    phrase: «ابشر نسويلك احلى سيره ذاتيه» identifies the private chat's topic.
    """
    text = _normalized_arabic_text(value).strip()
    return bool(text and _ACADEMIC_OBJECT_RE.search(text))


def private_text_without_phones(value: Any) -> str:
    """Remove all phone candidates while preserving the surrounding topic."""
    text = _PHONE_CANDIDATE_RE.sub(' ', _latin_digits(value))
    text = re.sub(r'[ \t]+', ' ', text)
    text = re.sub(r' *\n *', '\n', text)
    return text.strip(' \t\r\n-–—:|،,;؛')[:2000]


_PRIVATE_ACK_RE = re.compile(
    r'^\W*(?:تم|كفو|كفوو|هلا|مرحبا|السلام\s+عليكم|شكرا|تسلم|'
    r'ماشي|اوكي|نعم|لا|اي|ايوه|طيب|تمام|كويس|كيف|صح|رقم|الرقم|واتس|واتساب|'
    r'ok|okay|yes|no|thanks)\W*$', re.IGNORECASE)


def is_substantive_private_text(value: Any) -> bool:
    """Any useful private-chat text, while excluding bare acknowledgements."""
    text = str(value or '').strip()
    if not text or text.startswith('/start') or _PRIVATE_ACK_RE.fullmatch(text):
        return False
    letters = re.sub(r'[\W_\d]+', '', text, flags=re.UNICODE)
    return len(letters) >= 4


class ContactRelay:
    """Capture private phone messages and relay them to one target channel."""

    def __init__(self, monitor: Any, worker_enabled: bool = True):
        self.monitor = monitor
        config = getattr(monitor, 'config', None)
        self.enabled = bool(getattr(config, 'contact_relay_enabled', False))
        self.target = getattr(config, 'contact_relay_target_channel', 0)
        self.bot_token = str(getattr(config, 'bot_token', '') or '')
        self.db_path = getattr(getattr(monitor, 'db', None), 'db_path', '')
        self.worker_enabled = worker_enabled
        self._conn: Optional[aiosqlite.Connection] = None
        self._db_lock = asyncio.Lock()
        self._session: Optional[aiohttp.ClientSession] = None
        self._worker_task: Optional[asyncio.Task] = None
        self._wake = asyncio.Event()
        self._running = False
        self._tasks = set()
        self._memory_requests: Dict[int, Tuple[str, float]] = {}
        self._remembered_keys = set()
        self._last_target_warning = 0.0
        self._last_failure_delay = 0.0

    @staticmethod
    def parse_target(raw: Any) -> Any:
        value = str(raw or '').strip()
        if not value or value == '0':
            return 0
        try:
            return int(value)
        except ValueError:
            return value if value.startswith('@') else '@' + value

    @staticmethod
    def _clean_request_text(value: Any) -> str:
        # خمس رسائل قد تتجاوز 2000 حرف؛ يبقى النص داخل حد رسالة تيليجرام.
        return str(value or '').strip()[:3500]

    async def start(self) -> None:
        if not self.enabled:
            logging.info('[CONTACT-RELAY] disabled by configuration')
            return
        if self._running:
            return
        if not self.db_path:
            raise RuntimeError('contact relay database path is unavailable')
        self._conn = await aiosqlite.connect(self.db_path, timeout=5.0)
        await self._conn.execute('PRAGMA journal_mode=WAL')
        await self._conn.execute('PRAGMA busy_timeout=5000')
        await self._conn.execute('PRAGMA synchronous=NORMAL')
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS contact_relay_requests (
                sender_id INTEGER PRIMARY KEY,
                raw_text TEXT NOT NULL,
                chat_id INTEGER NOT NULL DEFAULT 0,
                msg_id INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            )
        """)
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS contact_relay_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_key TEXT NOT NULL UNIQUE,
                account_key TEXT NOT NULL,
                peer_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                phone TEXT NOT NULL,
                request_text TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                channel_message_id INTEGER,
                last_error TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                sent_at REAL
            )
        """)
        await self._conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_contact_relay_outbox_status
            ON contact_relay_outbox(status, id)
        """)
        # A stopped process can leave a claimed row behind. Resume it; the
        # unique source key still prevents ordinary duplicate event delivery.
        await self._conn.execute(
            "UPDATE contact_relay_outbox SET status='pending' "
            "WHERE status='publishing'")
        await self._conn.commit()
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20))
        self._running = True
        if self.worker_enabled:
            self._worker_task = asyncio.create_task(self._worker())
        logging.info(
            '[CONTACT-RELAY] started; private phone capture active; '
            'target_configured=%s', bool(self.target))

    def _spawn(self, coro) -> None:
        try:
            task = asyncio.create_task(coro)
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        except Exception:
            try:
                coro.close()
            except Exception:
                pass

    def remember_request(self, sender_id: Any, raw_text: Any,
                         chat_id: Any = 0, msg_id: Any = 0,
                         captured_at: Any = None) -> None:
        """Index request text without delaying group-message capture."""
        if not self.enabled:
            return
        text = self._clean_request_text(raw_text)
        try:
            sid = int(sender_id or 0)
            cid = int(chat_id or 0)
            mid = int(msg_id or 0)
        except (TypeError, ValueError):
            return
        if sid <= 0 or not text:
            return
        dedup_key = (sid, cid, mid)
        if mid > 0 and dedup_key in self._remembered_keys:
            return
        if mid > 0:
            self._remembered_keys.add(dedup_key)
            if len(self._remembered_keys) > 20000:
                self._remembered_keys.clear()
                self._remembered_keys.add(dedup_key)
        try:
            now = float(captured_at) if captured_at is not None else time.time()
        except (TypeError, ValueError):
            now = time.time()
        previous_ts = self._memory_requests.get(sid, ('', 0.0))[1]
        if now >= previous_ts:
            self._memory_requests.pop(sid, None)
            self._memory_requests[sid] = (text, now)
            while len(self._memory_requests) > 10000:
                self._memory_requests.pop(next(iter(self._memory_requests)))
        self._spawn(self._remember_request_db(sid, text, cid, mid, now))

    def remember_candidate_message(self, sender_id: Any, raw_text: Any,
                                   chat_id: Any = 0, msg_id: Any = 0,
                                   captured_at: Any = None) -> None:
        """Index broad academic requests even when the main filter rejects them."""
        if is_request_candidate(raw_text):
            self.remember_request(
                sender_id, raw_text, chat_id, msg_id, captured_at)

    async def _remember_request_db(self, sender_id: int, raw_text: str,
                                   chat_id: int, msg_id: int,
                                   updated_at: float) -> None:
        if self._conn is None:
            return
        try:
            async with self._db_lock:
                await self._conn.execute("""
                    INSERT INTO contact_relay_requests
                        (sender_id, raw_text, chat_id, msg_id, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(sender_id) DO UPDATE SET
                        raw_text=excluded.raw_text,
                        chat_id=excluded.chat_id,
                        msg_id=excluded.msg_id,
                        updated_at=excluded.updated_at
                    WHERE excluded.updated_at >= contact_relay_requests.updated_at
                """, (sender_id, raw_text, chat_id, msg_id, updated_at))
                await self._conn.commit()
        except Exception as exc:
            logging.warning(
                '[CONTACT-RELAY] request index write failed: %s',
                type(exc).__name__)

    def _memory_request_text(self, sender_id: int) -> Tuple[str, float]:
        # الذاكرة مخصصة لموضوعات كُتبت في نفس المحادثة الخاصة فقط.
        return self._memory_requests.get(sender_id, ('', 0.0))

    async def _private_history_request_text(self, event: Any) -> Optional[str]:
        """Return labelled context only when the watcher started the chat.

        None means the customer started the conversation or its initiator could
        not be verified. In both cases the phone event must not be published.
        """
        event_id = int(getattr(event, 'id', 0) or 0)
        chat_id = getattr(event, 'chat_id', None)
        current_text = private_text_without_phones(
            getattr(event, 'raw_text', '') or '')
        current_out = bool(getattr(event, 'out', False))
        # iter_messages يقرأ من الأحدث للأقدم. deque يحتفظ بأقدم خمس رسائل
        # نصية فقط، بينما first_out يتغير حتى يصل إلى أول رسالة فعلية.
        texts = deque([(current_out, current_text)] if current_text else [],
                      maxlen=5)
        first_out = current_out
        history_complete = False
        try:
            client = getattr(event, 'client', None)
            # input_chat يحمل access_hash ويمنع فشل حل الكيان في بعض الخواص.
            entity = getattr(event, 'input_chat', None) or chat_id
            if client is None or entity is None:
                return None
            # limit=None يصل إلى أول رسالة، وكلا الاتجاهين مشمولان.
            async for message in client.iter_messages(entity, limit=None):
                try:
                    message_id = int(getattr(message, 'id', 0) or 0)
                    if message_id == event_id:
                        continue
                    # out=True للمراقب وout=False للعميل، حتى في الرسائل
                    # التي لا تحتوي نصًا وتُستخدم لتحديد بادئ المحادثة.
                    first_out = bool(getattr(message, 'out', False))
                    raw_text = (getattr(message, 'raw_text', '')
                                or getattr(message, 'message', '') or '')
                    text = private_text_without_phones(raw_text)
                    if text:
                        texts.append((first_out, text))
                except (TypeError, ValueError):
                    # رسالة واحدة غير مكتملة لا توقف قراءة بقية المحادثة.
                    continue
            history_complete = True
        except Exception as exc:
            logging.info(
                '[CONTACT-RELAY] private history lookup unavailable: %s',
                type(exc).__name__)
        # لا ننشر إلا بعد قراءة البداية كاملة وإثبات أن المراقب هو البادئ.
        if not history_complete or not first_out:
            return None
        lines = [
            ('(المراقب) ' if out else '(العميل) ') + text
            for out, text in reversed(texts)
        ]
        return self._clean_request_text('\n'.join(lines))

    async def resolve_request_text(self, sender_id: int,
                                   event: Any = None) -> str:
        if event is not None:
            # لا يُستخدم سجل المجموعات أو محادثة أخرى كمصدر لنص هذا الخاص.
            return await self._private_history_request_text(event)
        # توافق للاستدعاءات القديمة التي لا تملك حدث محادثة خاصة.
        best_text, best_ts = self._memory_request_text(sender_id)
        if self._conn is not None:
            try:
                async with self._db_lock:
                    cursor = await self._conn.execute(
                        'SELECT raw_text, updated_at FROM contact_relay_requests '
                        'WHERE sender_id=?', (sender_id,))
                    row = await cursor.fetchone()
                if row and float(row[1] or 0.0) >= best_ts:
                    best_text = self._clean_request_text(row[0])
            except Exception as exc:
                logging.info(
                    '[CONTACT-RELAY] request lookup unavailable: %s',
                    type(exc).__name__)
        return best_text

    def _account_key(self, source_phone: Any) -> str:
        try:
            fn = getattr(self.monitor, '_account_log_id', None)
            if callable(fn):
                return str(fn(source_phone))
        except Exception:
            pass
        return hashlib.sha256(
            ('contact-relay-account:' + str(source_phone or '')).encode()
        ).hexdigest()[:16]

    def _monitored_user_ids(self) -> set:
        """Telegram IDs of connected monitored accounts, without new sessions."""
        ids = set()
        clients = getattr(self.monitor, 'user_clients', {}) or {}
        try:
            values = clients.values()
        except AttributeError:
            return ids
        for client in values:
            candidates = [
                getattr(client, '_self_id', None),
                getattr(client, 'self_id', None),
                getattr(getattr(client, '_self', None), 'id', None),
            ]
            for value in candidates:
                try:
                    user_id = int(value or 0)
                except (TypeError, ValueError):
                    continue
                if user_id > 0:
                    ids.add(user_id)
        return ids

    def _is_monitored_phone(self, phone: Any) -> bool:
        """Block a monitored account's number even when quoted in a private chat."""
        target = normalize_phone(phone).lstrip('+')
        if not target:
            return False
        clients = getattr(self.monitor, 'user_clients', {}) or {}
        try:
            source_phones = clients.keys()
        except AttributeError:
            return False
        for source_phone in source_phones:
            monitored = normalize_phone(source_phone).lstrip('+')
            if monitored and monitored == target:
                return True
        return False

    async def handle_event(self, event: Any, source_phone: Any) -> bool:
        """Queue one private phone message. Returns True only when phone found."""
        if not self.enabled or self._conn is None:
            return False
        try:
            if not bool(getattr(event, 'is_private', False)):
                return False
            message = getattr(event, 'message', None)
            # لا يُقبل الرقم من رسالة المراقب الصادرة حتى لو وصل الحدث بعلامة
            # خاطئة؛ استخراج موضوع المحادثة من الطرفين لا يغيّر هذا القيد.
            if (bool(getattr(event, 'out', False))
                    or bool(getattr(message, 'out', False))):
                return False
            sender = getattr(event, 'sender', None)
            if bool(getattr(sender, 'bot', False)):
                return False
            peer_id = int(getattr(event, 'sender_id', 0)
                          or getattr(event, 'chat_id', 0) or 0)
            message_id = int(getattr(event, 'id', 0) or 0)
        except (TypeError, ValueError):
            return False
        if peer_id <= 0 or message_id <= 0:
            return False
        # رسالة بين حسابين مراقبين ليست رسالة عميل.
        if peer_id in self._monitored_user_ids():
            return False
        phone = extract_event_phone(event)
        if phone and self._is_monitored_phone(phone):
            return False
        if not phone:
            # إذا كتب العميل موضوع طلبه في الخاص قبل إرسال الرقم، يبقى
            # متاحًا للربط دون حفظ بقية المحادثة أو مسح الرسائل القديمة.
            self.remember_candidate_message(
                peer_id, getattr(event, 'raw_text', '') or '',
                0, message_id, time.time())
            return False
        request_text = await self.resolve_request_text(peer_id, event)
        if request_text is None:
            # العميل هو البادئ، أو تعذر إثبات أن المراقب بدأ المحادثة.
            return False
        account_key = self._account_key(source_phone)
        source_key = hashlib.sha256(
            f'{account_key}\0{peer_id}\0{message_id}'.encode()
        ).hexdigest()
        now = time.time()
        inserted = False
        try:
            async with self._db_lock:
                cursor = await self._conn.execute("""
                    INSERT OR IGNORE INTO contact_relay_outbox
                        (source_key, account_key, peer_id, message_id, phone,
                         request_text, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, (source_key, account_key, peer_id, message_id,
                      phone, request_text, now, now))
                inserted = bool(cursor.rowcount)
                await self._conn.commit()
        except Exception as exc:
            logging.error(
                '[CONTACT-RELAY] outbox write failed: %s',
                type(exc).__name__)
            return False
        if inserted:
            logging.info(
                '[CONTACT-RELAY] queued private phone event account=%s '
                'peer_id=%s msg_id=%s request_text=%s',
                account_key, peer_id, message_id, bool(request_text))
            self._wake.set()
        return True

    async def _claim_next(self):
        async with self._db_lock:
            cursor = await self._conn.execute(
                "SELECT * FROM contact_relay_outbox "
                "WHERE status='pending' ORDER BY id LIMIT 1")
            row = await cursor.fetchone()
            if row is None:
                return None
            await self._conn.execute(
                "UPDATE contact_relay_outbox SET status='publishing', "
                "attempts=attempts+1, updated_at=? WHERE id=? AND status='pending'",
                (time.time(), row[0]))
            changed = cursor.rowcount
            await self._conn.commit()
        if not changed:
            return None
        cursor = await self._conn.execute(
            'SELECT * FROM contact_relay_outbox WHERE id=?', (row[0],))
        return await cursor.fetchone()

    async def _send_to_channel(self, text: str, phone: str = '') -> int:
        if not self.target:
            now = time.time()
            if now - self._last_target_warning >= 60:
                logging.warning(
                    '[CONTACT-RELAY] target channel not configured; '
                    'phone events remain safely queued')
                self._last_target_warning = now
            raise RuntimeError('target_not_configured')
        if not self.bot_token:
            raise RuntimeError('bot_token_unavailable')
        url = 'https://api.telegram.org/bot' + self.bot_token + '/sendMessage'
        data = {
            'chat_id': str(self.target),
            'text': text,
            'disable_web_page_preview': 'true',
        }
        wa_number = whatsapp_number(phone)
        if wa_number:
            data['reply_markup'] = json.dumps({
                'inline_keyboard': [[{
                    'text': 'مراسلة',
                    'url': 'https://wa.me/' + wa_number,
                }]],
            }, ensure_ascii=False)
        async with self._session.post(url, data=data) as response:
            payload = await response.json(content_type=None)
        if response.status != 200 or not payload.get('ok'):
            description = str(payload.get('description') or '')
            # Telegram sometimes supplies retry_after for rate limiting.
            retry_after = 0
            try:
                retry_after = int(
                    (payload.get('parameters') or {}).get('retry_after') or 0)
            except (TypeError, ValueError):
                retry_after = 0
            error = RuntimeError('telegram_http_%s' % response.status)
            error.retry_after = min(max(retry_after, 0), 3600)
            raise error
        return int((payload.get('result') or {}).get('message_id') or 0)

    async def _mark_sent(self, row_id: int, channel_message_id: int) -> None:
        async with self._db_lock:
            await self._conn.execute(
                "UPDATE contact_relay_outbox SET status='sent', "
                'channel_message_id=?, last_error=\'\', updated_at=?, sent_at=? '
                'WHERE id=?',
                (channel_message_id, time.time(), time.time(), row_id))
            await self._conn.commit()

    async def _mark_pending(self, row_id: int, error_name: str) -> None:
        async with self._db_lock:
            await self._conn.execute(
                "UPDATE contact_relay_outbox SET status='pending', "
                'last_error=?, updated_at=? WHERE id=?',
                (error_name[:80], time.time(), row_id))
            await self._conn.commit()

    async def drain_once(self) -> bool:
        """Publish at most one pending row. Exposed for deterministic tests."""
        self._last_failure_delay = 0.0
        if not self._running or self._conn is None:
            return False
        row = await self._claim_next()
        if row is None:
            return False
        request_text = self._clean_request_text(row[6])
        phone = str(row[5])
        # لا يدخل هذا المسار إلا رقم وارد من العميل؛ أرقام المراقبين
        # ورسائلهم الصادرة محجوبة قبل إنشاء صف outbox.
        phone_text = '(العميل) ' + phone
        text = ((request_text + '\n' + phone_text)
                if request_text else phone_text)
        try:
            channel_message_id = await self._send_to_channel(text, phone)
            await self._mark_sent(row[0], channel_message_id)
            logging.info(
                '[CONTACT-RELAY] published outbox_id=%s channel_message_id=%s',
                row[0], channel_message_id)
        except Exception as exc:
            await self._mark_pending(row[0], type(exc).__name__)
            logging.warning(
                '[CONTACT-RELAY] publish deferred outbox_id=%s error=%s',
                row[0], type(exc).__name__)
            delay = getattr(exc, 'retry_after', 0)
            self._last_failure_delay = float(
                delay or (60 if str(exc) == 'target_not_configured' else 2))
        return True

    async def _worker(self) -> None:
        delay = 0.0
        while self._running:
            try:
                worked = await self.drain_once()
                delay = 0.0 if worked else min(delay + 1.0, 5.0)
                if worked:
                    if self._last_failure_delay:
                        await asyncio.sleep(self._last_failure_delay)
                    continue
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logging.error(
                    '[CONTACT-RELAY] worker recovered from error: %s',
                    type(exc).__name__)
                delay = min(max(delay * 2, 1.0), 30.0)
            self._wake.clear()
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=delay or 1.0)
            except asyncio.TimeoutError:
                pass

    async def flush_request_index(self) -> None:
        tasks = [task for task in self._tasks if not task.done()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def stop(self) -> None:
        self._running = False
        self._wake.set()
        if self._worker_task and not self._worker_task.done():
            self._worker_task.cancel()
            try:
                await self._worker_task
            except (asyncio.CancelledError, Exception):
                pass
        self._worker_task = None
        await self.flush_request_index()
        if self._session is not None:
            await self._session.close()
            self._session = None
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
