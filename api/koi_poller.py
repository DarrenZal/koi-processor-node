"""
KOI-net Polling Client

Background asyncio task that polls peer nodes for events.
Integrates into FastAPI startup as a background task.

Flow:
1. Read configured edges from koi_net_edges table
2. For each POLL edge where we are the target:
   - POST /koi-net/events/poll to source node
   - For each event: resolve entity, create cross-reference
   - Confirm after successful processing
3. Sleep poll_interval seconds, repeat
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import asyncpg
import httpx

from api.koi_envelope import (
    sign_envelope,
    is_signed_envelope,
    verify_envelope,
    load_public_key_from_der_b64,
    unwrap_and_verify_response,
    EnvelopeError,
)
from api.koi_protocol import (
    NodeProfile, complete_manifest, koi_net_event, koi_net_url, timestamp_to_z_format, valid_peer_base_url,
)
import api.koi_net_floor  # noqa: F401  (Python >= 3.12, before any koi_net import)
from koi_net.protocol.api.paths import BROADCAST_EVENTS_PATH, POLL_EVENTS_PATH
from api.koi_net_barred import BARRED_NODE_STATUSES, barred_keys, canonical_key_b64, key_is_barred, node_is_barred
from api.document_federation import should_dispatch_as_document
from api.event_queue import event_in_edge_scope, extract_rid_type

logger = logging.getLogger(__name__)

_LABEL_UNSAFE = re.compile(r"[^A-Za-z0-9_.:-]")


_MAX_SCOPE_LABELS = 20


def _scope_label(rid: Any, contents: Any) -> str:
    """A short log label for a rejected event: the marker and label that decided it, never its content.

    It follows event_in_edge_scope's order. The label comes from the peer, so it is
    cut to 40 safe characters.
    """
    rid_type = str(extract_rid_type(rid) if isinstance(rid, str) else None)
    if isinstance(contents, dict) and contents.get("_vault_sync"):
        raw = "vault:" + rid_type
    elif isinstance(contents, dict) and contents.get("_koi_share"):
        raw = "share:" + rid_type
    elif isinstance(contents, dict) and "_koi_domain" in contents:
        raw = "domain:" + str(contents.get("_koi_domain"))
    elif isinstance(contents, dict) and isinstance(rid, str) and should_dispatch_as_document(rid, contents):
        raw = "document:" + rid_type
    else:
        raw = "type:" + rid_type
    return _LABEL_UNSAFE.sub("_", raw)[:40]

# Default polling interval (seconds)
DEFAULT_POLL_INTERVAL = int(os.getenv("KOI_POLL_INTERVAL", "60"))

# Max consecutive failures before exponential backoff caps
MAX_BACKOFF = 600  # 10 minutes


def _bool_env(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


REQUIRE_SIGNED_REQUESTS = _bool_env(
    "KOI_REQUIRE_SIGNED_ENVELOPES",
    _bool_env("KOI_STRICT_MODE", False),
)
REQUIRE_SIGNED_RESPONSES = _bool_env(
    "KOI_REQUIRE_SIGNED_RESPONSES",
    _bool_env("KOI_STRICT_MODE", False),
)
COMMONS_INTAKE_ENABLED = _bool_env("KOI_COMMONS_INTAKE_ENABLED", False)
COMMONS_AUTO_APPROVE = _bool_env("KOI_COMMONS_AUTO_APPROVE", False)


def _peer_does_not_know_us(resp) -> bool:
    """A peer's refusal because it has no key for us (first contact), not any other refusal."""
    try:
        body = resp.json()
    except ValueError:
        return False
    return isinstance(body, dict) and (body.get("error") == "unknown_node" or body.get("error_code") == "UNKNOWN_SOURCE_NODE")


class KOIPoller:
    """Background poller for KOI-net federation."""

    def __init__(
        self,
        pool: asyncpg.Pool,
        node_rid: str,
        private_key=None,
        node_profile: Optional[NodeProfile] = None,
        poll_interval: int = DEFAULT_POLL_INTERVAL,
        pipeline=None,
        use_pipeline: bool = False,
        event_queue=None,
    ):
        self.pool = pool
        self.node_rid = node_rid
        self.private_key = private_key
        self.node_profile = node_profile
        self.poll_interval = poll_interval
        self.pipeline = pipeline
        self.use_pipeline = use_pipeline
        self.event_queue = event_queue
        self.vault_sync = None  # Set by koi_net_router if vault sync enabled
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._backoff: Dict[str, int] = {}  # node_rid -> consecutive failures (POLL)
        self._webhook_backoff: Dict[str, int] = {}  # node_rid -> consecutive failures (WEBHOOK)
        self._next_poll_retry_at: Dict[str, datetime] = {}  # node_rid -> next allowed retry time
        self._next_webhook_retry_at: Dict[str, datetime] = {}  # node_rid -> next allowed retry time

    async def start(self):
        """Start the background polling task."""
        self._running = True
        self._task = asyncio.create_task(self._poll_loop())
        logger.info(f"Poller started (interval={self.poll_interval}s)")

    async def stop(self):
        """Stop the background polling task."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Poller stopped")

    @staticmethod
    def _compute_backoff_seconds(failures: int) -> int:
        """Exponential backoff with an upper bound."""
        return min(30 * (2 ** max(failures - 1, 0)), MAX_BACKOFF)

    def _should_skip_for_backoff(
        self,
        node_rid: str,
        failures_map: Dict[str, int],
        retry_at_map: Dict[str, datetime],
        channel: str,
    ) -> bool:
        """Return True if node is still cooling down before next retry."""
        retry_at = retry_at_map.get(node_rid)
        if retry_at is None:
            return False
        now = datetime.now(timezone.utc)
        if retry_at <= now:
            retry_at_map.pop(node_rid, None)
            return False
        remaining = max(1, int((retry_at - now).total_seconds()))
        logger.debug(
            "%s backoff active for %s: %ss remaining (failures=%s)",
            channel,
            node_rid,
            remaining,
            failures_map.get(node_rid, 0),
        )
        return True

    def _record_failure(
        self,
        node_rid: str,
        failures_map: Dict[str, int],
        retry_at_map: Dict[str, datetime],
        channel: str,
        message: str,
    ) -> None:
        """Increment failure count and schedule next retry time."""
        failures = failures_map.get(node_rid, 0) + 1
        failures_map[node_rid] = failures
        backoff_seconds = self._compute_backoff_seconds(failures)
        retry_at_map[node_rid] = datetime.now(timezone.utc) + timedelta(seconds=backoff_seconds)
        logger.warning(
            "%s (%s failure #%s, next retry in %ss)",
            message,
            channel,
            failures,
            backoff_seconds,
        )

    def _record_success(
        self,
        node_rid: str,
        failures_map: Dict[str, int],
        retry_at_map: Dict[str, datetime],
        channel: str,
    ) -> None:
        """Clear backoff state on successful exchange."""
        previous_failures = failures_map.pop(node_rid, 0)
        retry_at_map.pop(node_rid, None)
        if previous_failures > 0:
            logger.info(
                "%s recovered for %s after %s consecutive failures",
                channel,
                node_rid,
                previous_failures,
            )

    async def _poll_loop(self):
        """Main polling loop."""
        while self._running:
            try:
                await self._poll_all_peers()
                await self._push_webhook_peers()
                # Vault sync cycle (if configured)
                if self.vault_sync:
                    try:
                        await self.vault_sync.run_cycle()
                    except Exception as e:
                        logger.error(f"Vault sync cycle error: {e}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Poller error: {e}")

            await asyncio.sleep(self.poll_interval)

    async def _poll_all_peers(self):
        """Poll all configured peer nodes."""
        async with self.pool.acquire() as conn:
            # Find POLL edges where we are the target (we poll from source)
            edges = await conn.fetch(
                """
                SELECT e.source_node, e.rid_types, e.metadata,
                       n.base_url, n.public_key
                FROM koi_net_edges e
                JOIN koi_net_nodes n ON n.node_rid = e.source_node
                WHERE e.target_node = $1
                  AND e.edge_type = 'POLL'
                  AND e.status = 'APPROVED'
                  AND n.status <> ALL($2::text[])  -- never poll a node an operator rejected (register 26)
                """,
                self.node_rid, list(BARRED_NODE_STATUSES),
            )

        async with self.pool.acquire() as conn:
            barred = await barred_keys(conn)
        edges = [e for e in edges if canonical_key_b64(e["public_key"]) not in barred]
        own_url = self.node_profile.base_url if self.node_profile else None
        for edge in edges:
            source_node = edge["source_node"]
            # A stored URL came from a profile we cannot vouch for (/handshake accepts one
            # unsigned); never send a signed request to one that fails the check.
            base_url = valid_peer_base_url(edge["base_url"], own_url)
            if not base_url:
                logger.warning(f"No usable base_url for {source_node}, skipping")
                continue

            if self._should_skip_for_backoff(
                source_node,
                self._backoff,
                self._next_poll_retry_at,
                "POLL",
            ):
                continue

            try:
                await self._poll_peer(
                    source_node=source_node,
                    base_url=base_url,
                    rid_types=edge["rid_types"],
                    peer_public_key_b64=edge["public_key"],
                )
                self._record_success(
                    source_node,
                    self._backoff,
                    self._next_poll_retry_at,
                    "POLL",
                )
            except httpx.ConnectError:
                self._record_failure(
                    source_node,
                    self._backoff,
                    self._next_poll_retry_at,
                    "POLL",
                    f"Peer {source_node} unreachable",
                )
            except Exception as e:
                self._record_failure(
                    source_node,
                    self._backoff,
                    self._next_poll_retry_at,
                    "POLL",
                    f"Poll failed for {source_node}: {type(e).__name__}: {e!r}",
                )

    async def _push_webhook_peers(self):
        """Push events to WEBHOOK subscribers."""
        if not self.event_queue:
            return

        async with self.pool.acquire() as conn:
            # WEBHOOK: source = us (provider), target = subscriber
            edges = await conn.fetch(
                """SELECT e.target_node, e.rid_types, n.base_url, n.public_key,
                          (n.encryption_key IS NOT NULL OR n.ontology_uri IS NOT NULL) AS reads_extensions
                   FROM koi_net_edges e
                   JOIN koi_net_nodes n ON n.node_rid = e.target_node
                   WHERE e.source_node = $1
                     AND e.edge_type = 'WEBHOOK'
                     AND e.status = 'APPROVED'
                     AND n.status <> ALL($2::text[])  -- never push to a node an operator rejected""",
                self.node_rid, list(BARRED_NODE_STATUSES),
            )
            barred = await barred_keys(conn)
        # ...nor to one holding a barred key under another RID.
        edges = [e for e in edges if canonical_key_b64(e["public_key"]) not in barred]

        own_url = self.node_profile.base_url if self.node_profile else None
        for edge in edges:
            target_node = edge["target_node"]
            base_url = valid_peer_base_url(edge["base_url"], own_url)
            if not base_url:
                continue

            if self._should_skip_for_backoff(
                target_node,
                self._webhook_backoff,
                self._next_webhook_retry_at,
                "WEBHOOK",
            ):
                continue

            # Phase 1: Peek (no side effects)
            # mark_excluded: an event this edge's scope excludes is marked delivered, as
            # poll() does, so it cannot starve a narrow WEBHOOK edge.
            events = await self.event_queue.peek_undelivered(
                target_node, limit=50, rid_types=edge["rid_types"], mark_excluded=True
            )
            if not events:
                continue

            # Phase 2: Push to target's /events/broadcast. Divergence 24: the events are
            # built as koi-net's Event so a koi-net node's signature check passes; event_id
            # and our other row fields go only to a peer that runs our code.
            try:
                reads_extensions = bool(edge["reads_extensions"])
                wire, unrepresentable = [], []
                for e in events:
                    we = koi_net_event(e["rid"], e["event_type"],
                                       complete_manifest(e.get("manifest"), e["rid"], e.get("contents")),
                                       e.get("contents"), event_id=e.get("event_id"), extensions=reads_extensions)
                    (wire if we is not None else unrepresentable).append(we if we is not None else e["event_id"])
                if unrepresentable:
                    # A koi-net peer can never accept these: withheld for good, so
                    # they cannot sit at the head of this edge's queue.
                    await self.event_queue.mark_delivered(unrepresentable, target_node)
                    logger.info(f"WEBHOOK push to {target_node}: withheld {len(unrepresentable)} event(s) koi-net cannot represent")
                    events = [e for e in events if e["event_id"] not in set(unrepresentable)]
                if not wire:
                    continue
                payload = {"type": "events_payload", "events": wire}
                url = koi_net_url(base_url, BROADCAST_EVENTS_PATH)

                if self.private_key:
                    signed_payload = sign_envelope(
                        payload, self.node_rid, target_node, self.private_key
                    )
                else:
                    signed_payload = payload

                async with httpx.AsyncClient(timeout=15.0) as client:
                    resp = await client.post(url, json=signed_payload)

                # An empty 200 is a koi-net node's acknowledgement. From a node running our code
                # it means its membrane dropped the events, so it is not delivery.
                if resp.status_code == 200 and not reads_extensions and resp.content.strip() in (b"", b"null"):
                    # koi-net answers a broadcast with an empty body (spec 4.1.1; a null JSON
                    # body from its server). HTTP 200 is its acknowledgement of every event.
                    event_ids = [e["event_id"] for e in events]
                    await self.event_queue.mark_delivered(event_ids, target_node)
                    logger.info(f"WEBHOOK push to {target_node}: {len(events)} events delivered (empty reply)")
                    self._record_success(
                        target_node,
                        self._webhook_backoff,
                        self._next_webhook_retry_at,
                        "WEBHOOK",
                    )
                elif resp.status_code == 200:
                    raw_body = resp.json()
                    peer_key = edge["public_key"]

                    # Attempt 1: verify with cached key (may be None or stale)
                    try:
                        body = unwrap_and_verify_response(
                            raw_body, target_node, peer_key,
                            expected_target_node=self.node_rid,
                        )
                    except EnvelopeError:
                        # Attempt 2: refresh key from peer's /koi-net/health and retry
                        refreshed_key = await self._learn_peer_public_key(target_node, base_url)
                        if refreshed_key and refreshed_key != peer_key:
                            try:
                                body = unwrap_and_verify_response(
                                    raw_body, target_node, refreshed_key,
                                    expected_target_node=self.node_rid,
                                )
                            except EnvelopeError as e:
                                self._record_failure(
                                    target_node,
                                    self._webhook_backoff,
                                    self._next_webhook_retry_at,
                                    "WEBHOOK",
                                    (
                                        "WEBHOOK push to "
                                        f"{target_node}: response verification failed after key refresh: {e}"
                                    ),
                                )
                                continue
                        else:
                            self._record_failure(
                                target_node,
                                self._webhook_backoff,
                                self._next_webhook_retry_at,
                                "WEBHOOK",
                                (
                                    "WEBHOOK push to "
                                    f"{target_node}: response verification failed, key refresh unsuccessful"
                                ),
                            )
                            continue

                    queued_count = body.get("queued", 0)

                    if queued_count == len(events):
                        # Full success: mark all delivered
                        event_ids = [e["event_id"] for e in events]
                        await self.event_queue.mark_delivered(event_ids, target_node)
                        logger.info(f"WEBHOOK push to {target_node}: {len(events)} events delivered")
                        self._record_success(
                            target_node,
                            self._webhook_backoff,
                            self._next_webhook_retry_at,
                            "WEBHOOK",
                        )
                    else:
                        # Partial or zero success: mark NONE, retry all next cycle
                        logger.warning(
                            f"WEBHOOK push to {target_node}: {queued_count}/{len(events)} queued — "
                            f"marking none delivered, will retry all"
                        )
                else:
                    self._record_failure(
                        target_node,
                        self._webhook_backoff,
                        self._next_webhook_retry_at,
                        "WEBHOOK",
                        f"WEBHOOK push to {target_node} failed: HTTP {resp.status_code}",
                    )

            except httpx.ConnectError:
                self._record_failure(
                    target_node,
                    self._webhook_backoff,
                    self._next_webhook_retry_at,
                    "WEBHOOK",
                    f"WEBHOOK push to {target_node}: connection failed",
                )
            except Exception as e:
                self._record_failure(
                    target_node,
                    self._webhook_backoff,
                    self._next_webhook_retry_at,
                    "WEBHOOK",
                    f"WEBHOOK push to {target_node} error: {e}",
                )

    async def _learn_peer_public_key(
        self,
        source_node: str,
        base_url: str,
    ) -> Optional[str]:
        """Fetch a peer public key from /koi-net/health and persist it locally."""
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(koi_net_url(base_url, "/health"))
            if resp.status_code != 200:
                return None
            health = resp.json()
        except Exception:
            return None

        node = health.get("node") if isinstance(health, dict) else None
        if not isinstance(node, dict):
            return None

        detected_rid = node.get("node_rid")
        if detected_rid and detected_rid != source_node:
            logger.warning(
                f"Peer health RID mismatch for {base_url}: expected {source_node}, got {detected_rid}"
            )
            return None

        public_key = node.get("public_key")
        if not public_key:
            return None

        node_name = node.get("node_name") or source_node
        node_type = node.get("node_type") or "FULL"
        ontology_uri = node.get("ontology_uri")
        ontology_version = node.get("ontology_version")
        encryption_key = node.get("encryption_key")
        # The key must be the one the RID is bound to (the URL could serve any key), and a node
        # or key an operator barred is never learned or reactivated.
        from api.koi_net_router import _security_policy  # at call time: the router imports this module
        from api.node_identity import node_rid_matches_public_key
        try:
            served = load_public_key_from_der_b64(public_key)
        except Exception:
            served = None
        policy = _security_policy()
        if served is None or not node_rid_matches_public_key(
            source_node, served, allow_legacy16=policy["allow_legacy16"],
            allow_der64=policy["allow_der64"], allow_b64_64=policy["allow_b64_64"],
        ):
            logger.warning(f"Refusing the key at {base_url} for {source_node}: not bound to its RID")
            return None
        async with self.pool.acquire() as conn:
            if await node_is_barred(conn, source_node) or await key_is_barred(conn, public_key):
                logger.warning(f"Refusing to learn a key for {source_node}: the node or key was rejected")
                return None
            # Key pinning: check for mismatch before upsert
            existing_key = await conn.fetchval(
                "SELECT public_key FROM koi_net_nodes WHERE node_rid = $1",
                source_node,
            )
            if existing_key and existing_key != public_key:
                logger.warning(
                    "KEY MISMATCH for %s in _learn_peer_public_key — "
                    "pinned key starts with: %s... presented key starts with: %s... "
                    "Refusing to update. Manual re-approval required.",
                    source_node, existing_key[:20], public_key[:20],
                )
                return None

            await conn.execute(
                """
                INSERT INTO koi_net_nodes
                    (node_rid, node_name, node_type, base_url, public_key,
                     encryption_key, ontology_uri, ontology_version, status, last_seen)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'active', NOW())
                ON CONFLICT (node_rid) DO UPDATE SET
                    public_key = COALESCE(koi_net_nodes.public_key, EXCLUDED.public_key),
                    node_name = EXCLUDED.node_name,
                    node_type = EXCLUDED.node_type,
                    base_url = EXCLUDED.base_url,
                    encryption_key = COALESCE(EXCLUDED.encryption_key, koi_net_nodes.encryption_key),
                    ontology_uri = COALESCE(EXCLUDED.ontology_uri, koi_net_nodes.ontology_uri),
                    ontology_version = COALESCE(EXCLUDED.ontology_version, koi_net_nodes.ontology_version),
                    status = CASE WHEN koi_net_nodes.status IN ('rejected', 'revoked') THEN koi_net_nodes.status ELSE 'active' END,
                    last_seen = NOW()
                """,
                source_node,
                node_name,
                node_type,
                base_url,
                public_key,
                encryption_key,
                ontology_uri,
                ontology_version,
            )

        # Invalidate cached E2EE shared key if encryption key changed
        if encryption_key and self.vault_sync:
            self.vault_sync.invalidate_shared_key(source_node)

        logger.info(f"Learned public key for {source_node} from {koi_net_url(base_url, '/health')}")
        return public_key

    async def _send_handshake(self, source_node: str, base_url: str) -> bool:
        """Send our profile so a peer can register (or refresh) our public key and profile.

        Signed first: a peer that knows our key accepts a changed profile (base_url,
        encryption_key) only under that key's signature (koi-processor-node PR #15, register
        entry 26). A peer that does not know us yet cannot verify the signature and answers
        unknown_node; only then is the handshake sent unsigned, which is first contact.
        """
        if not self.node_profile:
            return False

        # issued_at lets a peer refuse a replay of an older signed handshake (register 26).
        # It rides inside the profile, which every version of ours ignores when unknown.
        profile = self.node_profile.model_dump(exclude_none=True)
        profile["issued_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        payload = {"type": "handshake", "profile": profile}
        attempts = []
        if self.private_key:
            attempts.append(("signed", sign_envelope(payload, self.node_rid, source_node, self.private_key)))
        attempts.append(("unsigned", payload))

        resp = None
        for kind, body in attempts:
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    resp = await client.post(koi_net_url(base_url, "/handshake"), json=body)
            except Exception as exc:
                logger.warning(f"Handshake to {source_node} failed: {exc}")
                return False
            if resp.status_code == 200 or kind == "unsigned" or not _peer_does_not_know_us(resp):
                break
            logger.info(f"Handshake to {source_node}: the peer does not know our key yet; sending first contact unsigned")

        if resp.status_code == 200:
            logger.info(f"Handshake accepted by {source_node}; peer should now have our public key")
            # Invalidate cached E2EE shared key (peer may have new encryption key)
            if self.vault_sync:
                self.vault_sync.invalidate_shared_key(source_node)
            return True

        logger.warning(
            f"Handshake to {source_node} failed: HTTP {resp.status_code} {resp.text[:200]}"
        )
        return False

    async def _poll_peer(
        self,
        source_node: str,
        base_url: str,
        rid_types: List[str],
        peer_public_key_b64: Optional[str] = None,
    ):
        """Poll a single peer node for events."""
        poll_payload = {"type": "poll_events", "limit": 50}

        # Sign if we have a private key
        if self.private_key:
            request_body = sign_envelope(
                poll_payload, self.node_rid, source_node, self.private_key
            )
        else:
            if REQUIRE_SIGNED_REQUESTS:
                logger.warning(
                    f"Poll {source_node}: KOI policy requires signed envelopes but no private key is loaded"
                )
                return
            request_body = poll_payload
            request_body["node_id"] = self.node_rid

        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(
                koi_net_url(base_url, POLL_EVENTS_PATH), json=request_body
            )

        if resp.status_code != 200:
            # Common first-run failure: remote peer doesn't yet have our public key.
            # Attempt a handshake and retry once before giving up.
            if (
                resp.status_code == 400
                and "No public key for" in resp.text
                and self.node_profile is not None
            ):
                logger.info(
                    f"Poll {source_node}: missing key on peer, attempting handshake self-heal"
                )
                if await self._send_handshake(source_node, base_url):
                    async with httpx.AsyncClient(timeout=30.0) as client:
                        resp = await client.post(
                            koi_net_url(base_url, POLL_EVENTS_PATH), json=request_body
                        )

            if resp.status_code != 200:
                logger.warning(
                    f"Poll {source_node}: HTTP {resp.status_code} {resp.text[:200]}"
                )
                return

        result = resp.json()

        # Unwrap signed response if present
        if is_signed_envelope(result):
            effective_peer_key = peer_public_key_b64
            if not effective_peer_key:
                effective_peer_key = await self._learn_peer_public_key(source_node, base_url)
            if not effective_peer_key:
                logger.warning(
                    f"Poll {source_node}: signed response but no peer public key is available"
                )
                return
            pub_key = load_public_key_from_der_b64(effective_peer_key)
            payload, _ = verify_envelope(
                result,
                pub_key,
                expected_source_node=source_node,
                expected_target_node=self.node_rid,
            )
            events = payload.get("events", [])
        else:
            if REQUIRE_SIGNED_RESPONSES:
                logger.warning(
                    f"Poll {source_node}: unsigned response rejected by KOI policy"
                )
                return
            events = result.get("events", [])

        if not events:
            return

        logger.info(f"Received {len(events)} events from {source_node}")

        # Process each event
        confirm_batch = []
        rejected: Dict[str, int] = {}
        for event in events:
            event_id = event.get("event_id")
            rid = event.get("rid")
            event_type = event.get("event_type", "NEW")
            contents = event.get("contents", {})
            manifest = event.get("manifest")

            if not rid:
                continue

            # Apply only what this edge declares. The provider's own filter is
            # the peer's code, so it cannot be relied on: a provider that ignores it
            # would have its undeclared domain events applied here. A rejection is a
            # final decision, so the event is confirmed and not applied.
            if not event_in_edge_scope(rid, contents, rid_types):
                label = _scope_label(rid, contents)
                if label not in rejected and len(rejected) >= _MAX_SCOPE_LABELS:
                    label = "other"
                rejected[label] = rejected.get(label, 0) + 1
                if event_id:
                    confirm_batch.append(event_id)
                continue

            try:
                await self._process_event(
                    rid=rid,
                    event_type=event_type,
                    contents=contents,
                    manifest=manifest,
                    source_node=source_node,
                    event_id=event_id,
                )
                if event_id:
                    confirm_batch.append(event_id)
            except Exception as e:
                logger.warning(f"Failed to process event {rid}: {e}")
                # Don't confirm — will re-deliver on next poll

        if rejected:
            logger.warning(
                "koi_poller.scope_reject source=%s rejected=%d by_type=%s",
                source_node,
                sum(rejected.values()),
                json.dumps(rejected, sort_keys=True),
            )

        # Confirm processed events
        if confirm_batch:
            await self._confirm_events(
                base_url=base_url,
                source_node=source_node,
                event_ids=confirm_batch,
            )

    async def _process_event(
        self,
        rid: str,
        event_type: str,
        contents: Dict[str, Any],
        manifest: Optional[Dict[str, Any]],
        source_node: str,
        event_id: Optional[str] = None,
    ):
        """Process a single event from a peer.

        Resolves the entity and creates a cross-reference.
        If the event is a document share (_koi_share marker), persist to
        koi_shared_documents for the shared_with_me endpoint.
        """
        # Vault sync events — must be first, before share handling and blanket FORGET
        if isinstance(contents, dict) and contents.get("_vault_sync"):
            if self.vault_sync:
                if contents.get("_reconcile"):
                    await self.vault_sync.apply_reconcile(contents, source_node)
                else:
                    await self.vault_sync.apply_event(
                        rid, event_type, contents, manifest or {}, source_node, event_id,
                    )
            else:
                logger.warning("vault_sync: received sync event but vault sync not enabled")
            return

        share_meta = contents.get("_koi_share_meta", {}) if isinstance(contents, dict) else {}
        recipient_type = (
            share_meta.get("recipient_type")
            if isinstance(share_meta, dict)
            else None
        ) or ((manifest or {}).get("recipient_type") if isinstance(manifest, dict) else None) or "peer"
        recipient_type = str(recipient_type).strip().lower()
        is_commons_share = recipient_type == "commons"
        is_staged_commons_intake = (
            event_type != "FORGET"
            and is_commons_share
            and COMMONS_INTAKE_ENABLED
            and not COMMONS_AUTO_APPROVE
        )

        # Persist inbound shares to dedicated table.
        # For FORGET, always attempt retraction (marker may not be present).
        if contents.get("_koi_share") or event_type == "FORGET":
            await self._persist_shared_document(
                rid=rid,
                event_type=event_type,
                contents=contents,
                manifest=manifest,
                source_node=source_node,
                event_id=event_id,
                recipient_type=recipient_type,
                intake_status="staged" if is_staged_commons_intake else None,
            )
            if is_staged_commons_intake:
                logger.info(
                    "Staged commons share %s from %s for manual intake approval",
                    rid,
                    source_node,
                )
                return

        # Domain events — full database replication via federation
        domain = contents.get("_koi_domain") if isinstance(contents, dict) else None
        if domain:
            from api.domain_event_handlers import apply_domain_event
            domain_payload = contents.get("payload", {})
            async with self.pool.acquire() as conn:
                await apply_domain_event(conn, domain, rid, event_type, domain_payload, source_node)
            return

        # Shape-based dispatch for federated DOCUMENTS.
        #
        # Registering a handler is not enough to reach it. The `_koi_domain`
        # marker above is written only by THIS node's domain emitters; a bundle
        # produced by a remote sensor (e.g. the koi-sensors newsletter sensor)
        # never carries it. Without this branch such an event falls through to
        # the entity path below, resolves to `local_uri='unresolved::'`, writes
        # one cross-ref row and DISCARDS the body — no error, no content. That
        # is the observed steady state for all 16 cross-ref rows this node has
        # ever received, and it would have made the handler dead code.
        #
        # Off by default (KOI_FEDERATE_DOCUMENTS); when off, `should_dispatch_as_
        # document` short-circuits before any import and the event takes exactly
        # the path it takes today.
        from api.document_federation import should_dispatch_as_document
        if should_dispatch_as_document(rid, contents):
            from api.domain_event_handlers import apply_domain_event, DOCUMENT_DOMAIN
            async with self.pool.acquire() as conn:
                await apply_domain_event(
                    conn, DOCUMENT_DOMAIN, rid, event_type, contents, source_node)
            return

        if event_type == "FORGET":
            # Mark cross-reference as removed
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM koi_net_cross_refs WHERE remote_rid = $1 AND remote_node = $2",
                    rid,
                    source_node,
                )
            logger.info(f"Removed cross-ref for forgotten RID {rid}")
            return

        # Extract entity info from contents
        entity_name = contents.get("name", "")
        entity_type = contents.get("@type", contents.get("entity_type", ""))
        # Strip bkc: prefix if present
        if entity_type.startswith("bkc:"):
            entity_type = entity_type[4:]

        if not entity_name:
            logger.debug(f"Event {rid} has no name in contents, storing cross-ref only")

        # Try to resolve against local registry
        local_uri = None
        confidence = None

        if entity_name:
            async with self.pool.acquire() as conn:
                # Tier 1: Exact match
                row = await conn.fetchrow(
                    """
                    SELECT fuseki_uri FROM entity_registry
                    WHERE normalized_text = $1 AND entity_type = $2
                    """,
                    entity_name.lower().strip(),
                    entity_type,
                )
                if row:
                    local_uri = row["fuseki_uri"]
                    confidence = 1.0

        # Create or update cross-reference
        async with self.pool.acquire() as conn:
            if local_uri:
                relationship = "same_as" if confidence == 1.0 else "related_to"
            else:
                # No local match — store as unresolved cross-ref
                local_uri = f"unresolved:{entity_type}:{entity_name}"
                relationship = "unresolved"
                confidence = 0.0

            # Check for existing cross-ref by remote_rid (may be unresolved)
            existing = await conn.fetchrow(
                "SELECT id, local_uri, relationship FROM koi_net_cross_refs WHERE remote_rid = $1 AND remote_node = $2",
                rid, source_node,
            )

            if existing:
                if existing["relationship"] == "unresolved" and relationship != "unresolved":
                    # Upgrade from unresolved to resolved
                    await conn.execute(
                        "UPDATE koi_net_cross_refs SET local_uri = $1, relationship = $2, confidence = $3 WHERE id = $4",
                        local_uri, relationship, confidence, existing["id"],
                    )
                    logger.info(f"Upgraded cross-ref {rid}: unresolved -> {relationship}")
                # else: already exists with same or better resolution, skip
            else:
                await conn.execute(
                    """
                    INSERT INTO koi_net_cross_refs
                        (local_uri, remote_rid, remote_node, relationship, confidence)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    local_uri,
                    rid,
                    source_node,
                    relationship,
                    confidence,
                )

        logger.info(
            f"Cross-ref: {rid} -> {local_uri} ({relationship}, conf={confidence})"
        )

    async def _persist_shared_document(
        self,
        rid: str,
        event_type: str,
        contents: Dict[str, Any],
        manifest: Optional[Dict[str, Any]],
        source_node: str,
        event_id: Optional[str] = None,
        recipient_type: str = "peer",
        intake_status: Optional[str] = None,
    ):
        """Persist an inbound shared document to koi_shared_documents.

        Idempotent: uses event_id to skip duplicate inserts on redelivery.
        """
        async with self.pool.acquire() as conn:
            sender_name = await conn.fetchval(
                "SELECT node_name FROM koi_net_nodes WHERE node_rid = $1",
                source_node,
            )

            if event_type == "FORGET":
                # Retract — mark existing rows, don't insert duplicate
                await conn.execute(
                    """
                    UPDATE koi_shared_documents SET status = 'retracted'
                    WHERE document_rid = $1 AND sender_node = $2 AND status != 'retracted'
                    """,
                    rid,
                    source_node,
                )
                logger.info(f"Retracted shared document {rid} from {source_node}")
            else:
                # Dedup: skip if we already have this event_id
                if event_id:
                    exists = await conn.fetchval(
                        "SELECT 1 FROM koi_shared_documents WHERE event_id = $1::UUID",
                        event_id,
                    )
                    if exists:
                        logger.debug(
                            f"Shared document {rid} already persisted (event_id={event_id}), skipping"
                        )
                        return

                effective_recipient_type = recipient_type if recipient_type in {"peer", "commons"} else "peer"
                effective_intake_status = (
                    intake_status
                    if intake_status in {"staged", "approved", "rejected"}
                    else ("none" if effective_recipient_type == "peer" else "approved")
                )
                row_status = "staged" if effective_intake_status == "staged" else "received"

                try:
                    await conn.execute(
                        """
                        INSERT INTO koi_shared_documents
                            (event_id, document_rid, sender_node, sender_name, event_type,
                             manifest, contents, message, received_at, status,
                             recipient_type, intake_status)
                        VALUES ($1::UUID, $2, $3, $4, $5, $6, $7, $8, NOW(), $9, $10, $11)
                        """,
                        event_id,
                        rid,
                        source_node,
                        sender_name,
                        event_type,
                        json.dumps(manifest) if manifest is not None else None,
                        json.dumps(contents),
                        contents.get("message", ""),
                        row_status,
                        effective_recipient_type,
                        effective_intake_status,
                    )
                except Exception as exc:
                    # Backward compatibility for pre-047 schema.
                    if "recipient_type" not in str(exc) and "intake_status" not in str(exc):
                        raise
                    await conn.execute(
                        """
                        INSERT INTO koi_shared_documents
                            (event_id, document_rid, sender_node, sender_name, event_type,
                             manifest, contents, message, received_at)
                        VALUES ($1::UUID, $2, $3, $4, $5, $6, $7, $8, NOW())
                        """,
                        event_id,
                        rid,
                        source_node,
                        sender_name,
                        event_type,
                        json.dumps(manifest) if manifest is not None else None,
                        json.dumps(contents),
                        contents.get("message", ""),
                    )
                logger.info(
                    f"Persisted shared document {rid} from {source_node} "
                    f"({sender_name}), recipient_type={effective_recipient_type}, intake={effective_intake_status}"
                )

    async def _confirm_events(
        self,
        base_url: str,
        source_node: str,
        event_ids: List[str],
    ):
        """Confirm receipt of events with the source node."""
        confirm_payload = {
            "type": "confirm_events",
            "event_ids": event_ids,
        }

        if self.private_key:
            request_body = sign_envelope(
                confirm_payload, self.node_rid, source_node, self.private_key
            )
        else:
            if REQUIRE_SIGNED_REQUESTS:
                logger.warning(
                    f"Confirm {source_node}: KOI policy requires signed envelopes but no private key is loaded"
                )
                return
            request_body = confirm_payload
            request_body["node_id"] = self.node_rid

        confirm_url = koi_net_url(base_url, "/events/confirm")
        logger.debug(f"Confirming {len(event_ids)} events at {confirm_url}: {event_ids}")

        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(confirm_url, json=request_body)
            if resp.status_code == 200:
                result = resp.json()
                if is_signed_envelope(result):
                    async with self.pool.acquire() as conn:
                        row = await conn.fetchrow(
                            "SELECT public_key FROM koi_net_nodes WHERE node_rid = $1",
                            source_node,
                        )
                    if row and row["public_key"]:
                        pub_key = load_public_key_from_der_b64(row["public_key"])
                        verify_envelope(
                            result,
                            pub_key,
                            expected_source_node=source_node,
                            expected_target_node=self.node_rid,
                        )
                        result = result.get("payload", {})
                    else:
                        logger.warning(
                            f"Confirm {source_node}: signed response cannot be verified (missing peer key)"
                        )
                        return
                elif REQUIRE_SIGNED_RESPONSES:
                    logger.warning(
                        f"Confirm {source_node}: unsigned response rejected by KOI policy"
                    )
                    return
                logger.info(
                    f"Confirmed {len(event_ids)} events with {source_node}: {result}"
                )
            else:
                logger.warning(
                    f"Confirm failed: HTTP {resp.status_code} from {source_node}: {resp.text}"
                )
        except Exception as e:
            # Confirm failure is harmless — events will re-deliver
            logger.warning(f"Confirm call failed for {source_node}: {e}")
