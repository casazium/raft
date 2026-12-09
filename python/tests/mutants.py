"""Planted bugs the tests are said to catch, for tests/mutate.py.

Each is a change to the code (`edits`: exact text, each found once, and what replaces it) and the
tests that fail with it. They are the mutants DECISIONS.md's sections name from "Disk I/O off the
event loop" on, less those a section records as surviving ("The rest of the named mutants"); a
mutant that the tests stop catching is a test that stopped testing what it was written for. Add the mutants
of a new change here, with `python3 -m tests.mutate --find <test ids> <name>` to see which tests
catch each.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Mutant:
    name: str
    path: str  # relative to python/
    edits: tuple[tuple[str, str], ...]
    tests: tuple[str, ...]  # unittest ids; the mutant is caught if one of them fails
    section: str  # where in DECISIONS.md it is named


_S = "raft_kv/server.py"
_T = "raft_kv/transport.py"
_ST = "raft_kv/storage.py"
_SYNC = "tests.test_server.BackgroundSyncTest"
_STO = "tests.test_storage.StorageTest"
_TR = "tests.test_transport.TransportTest"

_STRIP = 'msg = {**msg, "data": "", "done": False}  # the piece, without its text'
_RESEND = _TR[:-len("TransportTest")] + "SnapshotResendTest.test_the_same_piece_goes_whole_once_per_interval_and_anything_new_at_once"
_SNAP_COPY = '{**msg, "matchIndex": match, "lastIncludedIndex": 0, "offset": 0}'
_THROTTLE = "and (snapshot or loop.time() - s._reply_out"
_N = "raft_kv/node.py"
_PIECES = "tests.test_snapshot_pieces.PiecesTest."
_PATIENT = _PIECES + "test_a_server_being_caught_up_is_given_up_on_after_patience_checks_without_progress"
_IN_PIECES = _PIECES + "test_a_server_caught_up_by_a_snapshot_in_pieces_is_not_given_up_on_while_pieces_arrive"
_SLOW_NEW = _SYNC + ".test_a_new_server_on_a_slow_disk_is_caught_up_not_given_up_on"
_REPLAY = "tests.test_replay.ReplayTest.test_every_fixture_replays_exactly"
_NEW_SLOW = "A new server's first answers on a slow disk"
_HUNG = _SYNC + ".test_a_follower_whose_disk_hung_keeps_no_leader_in_office"
_HUNG_SEC = "A follower whose disk hung"
_SLOW_OK = _SYNC + ".test_a_slow_disk_that_works_keeps_sending_copies_past_the_limit"
_LIMIT_VALID = _SYNC + ".test_copy_limit_must_be_a_positive_number_or_none"

MUTANTS: tuple[Mutant, ...] = (
    # "Disk I/O off the event loop"
    Mutant("leader_commit_uncapped", _S,
           (('if kind == "AppendEntries" and pending and msg["leaderCommit"] > s._safe_commit:', "if False:"),),
           (_SYNC + ".test_a_leader_announces_no_commit_that_counted_its_unsynced_log", _SYNC + ".test_followers_hear_each_commit_once_the_sync_it_rests_on_is_done"), "Disk I/O off the event loop"),
    Mutant("snapshot_hold_reverted", _S,
           (('if not (kind == "InstallSnapshot" and pending and msg["lastIncludedIndex"] > s._safe_commit):',
             "if True:"),),
           (_SYNC + ".test_a_leader_sends_no_snapshot_past_what_its_disk_has", _SYNC + ".test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut", _SYNC + ".test_a_snapshot_one_entry_past_the_synced_commit_waits_too"), "Disk I/O off the event loop"),
    Mutant("snapshot_hold_off_by_one", _S,
           (('and msg["lastIncludedIndex"] > s._safe_commit):', 'and msg["lastIncludedIndex"] - 1 > s._safe_commit):'),),
           (_SYNC + ".test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut", _SYNC + ".test_a_snapshot_one_entry_past_the_synced_commit_waits_too"), "Disk I/O off the event loop"),
    Mutant("no_compaction_pause", _S,
           (("            s._pause_compaction()\n", ""), ("                s._resume_compaction()\n", "")),
           (_SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs",), "Disk I/O off the event loop"),
    Mutant("compaction_pause_never_lifted", _S, (("                s._resume_compaction()\n", ""),),
           (_SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs",), "Disk I/O off the event loop"),
    Mutant("no_commit_record", _S,
           (("            self._commits.append((self._sync_asked, v.commit_index))", "            pass"),),
           (_SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs", _SYNC + ".test_followers_hear_each_commit_once_the_sync_it_rests_on_is_done"), "Disk I/O off the event loop"),
    # "A leader that heard from no one"
    Mutant("no_early_copy", _S,
           (('s.transport.send(to, {**msg, "success": True, "matchIndex": match, "prevLogIndex": match})', "pass"),),
           (_SYNC + ".test_a_copy_claims_nothing_acknowledged_in_an_earlier_term", _SYNC + ".test_a_leader_stays_while_its_followers_disks_stall"), "A leader that heard from no one"),
    Mutant("copy_in_next_term", _S,
           (('if (held and msg["term"] == s._durable_term', 'if (held and msg["term"] <= s._durable_term + 1'),),
           (_SYNC + ".test_a_follower_sends_no_copy_in_a_term_not_on_its_disk", _SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk"), "A leader that heard from no one"),
    Mutant("copy_index_any_term", _S,
           (('match = s._acked[1] if s._acked[0] == msg["term"] else 0', "match = s._acked[1]"),),
           (_SYNC + ".test_a_copy_claims_nothing_acknowledged_in_an_earlier_term",), "A leader that heard from no one"),
    # "A path that drops packets"
    Mutant("silence_not_derived", _S,
           (("silence = max(1.0, 2 * cfg.election_timeout_max_ms / 1000)", "silence = 1.0"),),
           (_SYNC + ".test_the_silence_before_a_redial_follows_the_election_timeout",), "A path that drops packets"),
    Mutant("no_watch", _T, (("        if self.silence is not None:\n            self._watcher",
                              "        if False:\n            self._watcher"),),
           (_TR + ".test_a_peer_cut_off_by_a_silent_path_is_dialed_again", _TR + ".test_a_peer_that_never_answers_is_dialed_again_once_a_silence", _TR + ".test_a_peer_whose_way_back_went_silent_is_told_to_dial_again"), "A path that drops packets"),
    Mutant("no_silence_redial", _T, (("                    p.redial()\n", ""),),
           (_TR + ".test_a_peer_cut_off_by_a_silent_path_is_dialed_again",
            _TR + ".test_a_peer_that_never_answers_is_dialed_again_once_a_silence"), "A path that drops packets"),
    Mutant("no_inbound_close", _T, (("                        task.cancel()\n", "                        pass\n"),),
           (_TR + ".test_a_peer_whose_way_back_went_silent_is_told_to_dial_again",), "A path that drops packets"),
    Mutant("never_heard", _T, (("self._peers[frm].unanswered = None  # heard from", "pass  # heard from"),),
           (_SYNC + ".test_a_leadership_transfer_leaves_no_peer_looking_silent",
            _SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent",
            _TR + ".test_a_peer_that_answered_or_went_away_is_not_reported_silent",
            _TR + ".test_a_peer_that_answers_is_not_dialed_again"), "A path that drops packets"),
    Mutant("clock_on_any_write", _T,
           (("if self.asks and self.unanswered is None:", "if self.unanswered is None:"),),
           (_SYNC + ".test_a_leadership_transfer_leaves_no_peer_looking_silent",
            _TR + ".test_a_peer_that_answered_or_went_away_is_not_reported_silent",
            _TR + ".test_what_nothing_answers_and_a_peer_that_is_down_start_no_silence"), "A path that drops packets"),
    Mutant("clock_survives_connection", _T,
           (("                # and a peer that refuses the next is not written to, so not reported.\n"
             "                self.unanswered = None\n",
             "                # and a peer that refuses the next is not written to, so not reported.\n"),),
           (_TR + ".test_a_peer_that_answered_or_went_away_is_not_reported_silent",), "A path that drops packets"),
    # The watch's own reset is a backstop: a redial ends the connection, which resets the clock
    # too, so taking out the watch's alone is caught by nothing (3 of 3 runs). The connection's
    # alone is clock_survives_connection. Both: a redial every check.
    Mutant("clock_never_reset", _T,
           (("                    p.unanswered = None\n                    self.silences += 1",
             "                    self.silences += 1"),
            ("                # and a peer that refuses the next is not written to, so not reported.\n"
             "                self.unanswered = None\n",
             "                # and a peer that refuses the next is not written to, so not reported.\n")),
           (_TR + ".test_a_peer_that_never_answers_is_dialed_again_once_a_silence",), "A path that drops packets"),
    Mutant("watcher_not_stopped", _T, (("            tasks.append(self._watcher)", "            pass"),),
           (_TR + ".test_a_peer_that_never_answers_is_dialed_again_once_a_silence",), "A path that drops packets"),
    # "A snapshot on a slow disk"
    Mutant("snap_copy_reverted", _S,
           (('if kind in ("AppendEntriesReply", "InstallSnapshotReply"):', 'if kind == "AppendEntriesReply":'),),
           (_SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent",), "A snapshot on a slow disk"),
    Mutant("snap_copy_throttled", _S, ((_THROTTLE, "and (False or loop.time() - s._reply_out"),),
           (_SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent", _SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk"), "A snapshot on a slow disk"),
    Mutant("every_copy_unthrottled", _S, ((_THROTTLE, "and (True or loop.time() - s._reply_out"),),
           (_SYNC + ".test_a_copy_claims_nothing_acknowledged_in_an_earlier_term",), "A snapshot on a slow disk"),
    Mutant("snap_copy_claims_answer", _S, ((_SNAP_COPY, '{**msg, "lastIncludedIndex": 0, "offset": 0}'),),
           (_SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent", _SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk"), "A snapshot on a slow disk"),
    Mutant("snap_copy_names_snapshot", _S, ((_SNAP_COPY, '{**msg, "matchIndex": match}'),),
           (_SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent", _SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk"), "A snapshot on a slow disk"),
    Mutant("snap_copy_round_dropped", _S, ((_SNAP_COPY, _SNAP_COPY[:-1] + ', "round": 0}'),),
           (_SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk",), "A snapshot on a slow disk"),
    Mutant("snap_copy_any_term", _S,
           (('if (held and msg["term"] == s._durable_term', 'if (held and (snapshot or msg["term"] == s._durable_term)'),),
           (_SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk",), "A snapshot on a slow disk"),
    Mutant("snap_answer_not_acked", _S,
           (('if (snapshot or msg["success"]) and msg["term"] >= s._acked[0]:',
             'if (not snapshot and msg["success"]) and msg["term"] >= s._acked[0]:'),),
           (_SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk",), "A snapshot on a slow disk"),
    # The rest of what DECISIONS.md's sections name, added with their tests on 2026-12-08.
    # "Disk I/O off the event loop"
    Mutant('effects_never_held', _S,
           (('        if not self._held and upto <= self._sync_done:\n            effect()', '        if True:\n            effect()'),),
           (_SYNC + ".test_a_follower_replies_only_once_its_sync_is_done", _SYNC + ".test_a_leader_announces_no_commit_that_counted_its_unsynced_log", _SYNC + ".test_a_single_voter_sends_nothing_of_a_term_its_disk_could_forget",),
           'Disk I/O off the event loop'),
    Mutant("effects_mid_batch_not_held", _S,
           (("    def _persisted(self, record: PersistRecord) -> None:\n        self._dirty = True",
             "    def _persisted(self, record: PersistRecord) -> None:\n        pass"),),
           (_SYNC + ".test_an_effect_asked_for_after_a_write_waits_for_the_sync_not_yet_asked_for",), "Disk I/O off the event loop"),
    Mutant("hold_ignores_dirty", _S,
           (("upto = self._sync_asked + 1 if self._dirty else self._sync_asked", "upto = self._sync_asked"),),
           (_SYNC + ".test_an_effect_asked_for_after_a_write_waits_for_the_sync_not_yet_asked_for",), "Disk I/O off the event loop"),
    Mutant('leader_messages_any_term', _S,
           (('if kind in _SENT_AT_ONCE and msg["term"] <= s._durable_term:', 'if kind in _SENT_AT_ONCE:'),),
           (_SYNC + ".test_a_single_voter_sends_nothing_of_a_term_its_disk_could_forget",),
           'Disk I/O off the event loop'),
    Mutant('every_message_held', _S,
           (('if kind in _SENT_AT_ONCE and msg["term"] <= s._durable_term:', 'if False:'),),
           (_SYNC + ".test_a_leader_announces_no_commit_that_counted_its_unsynced_log", _SYNC + ".test_a_leader_waiting_for_its_disk_still_sends_heartbeats", _SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs", _SYNC + ".test_followers_hear_each_commit_once_the_sync_it_rests_on_is_done",),
           'Disk I/O off the event loop'),
    Mutant('safe_commit_with_sync_out', _S,
           (('        if self._sync_asked == self._sync_done:\n            # Every sync', '        if True:\n            # Every sync'),),
           (_SYNC + ".test_a_leader_announces_no_commit_that_counted_its_unsynced_log", _SYNC + ".test_a_leader_sends_no_snapshot_past_what_its_disk_has", _SYNC + ".test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut", _SYNC + ".test_a_snapshot_one_entry_past_the_synced_commit_waits_too", _SYNC + ".test_followers_hear_each_commit_once_the_sync_it_rests_on_is_done",),
           'Disk I/O off the event loop'),
    Mutant('no_next_sync', _S,
           (('            self._release(upto)\n            if self._sync_asked > self._sync_done:\n                self._start_sync()', '            self._release(upto)'),),
           (_SYNC + ".test_a_leader_announces_no_commit_that_counted_its_unsynced_log", _SYNC + ".test_a_term_written_during_a_sync_is_durable_only_after_the_next", _SYNC + ".test_answers_wait_for_the_sync_they_rest_on_and_share_the_next_one",),
           'Disk I/O off the event loop'),
    Mutant('no_stop_after_failed_op', _ST,
           (('            if self._broken is not None:\n                raise StorageError', '            if False:\n                raise StorageError'),),
           (_SYNC + ".test_a_leader_sends_no_snapshot_past_what_its_disk_has", _SYNC + ".test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut", _STO + ".test_on_another_thread_the_disk_sees_the_calls_in_order",),
           'Disk I/O off the event loop'),
    Mutant('mark_counts_itself', _ST,
           (('mark = encode_frame(_dumps({"synced": self._size}))', 'mark = encode_frame(_dumps({"synced": self._size + len(encode_frame(_dumps({"synced": self._size})))}))'),),
           (_STO + ".test_on_another_thread_the_disk_sees_the_calls_in_order",),
           'Disk I/O off the event loop'),
    Mutant('stop_not_waiting', _S,
           (('                    await asyncio.wrap_future(closed)', '                    pass'),),
           (_SYNC + ".test_stopping_during_a_sync_fails_the_callers_then_waits_for_the_disk",),
           'Disk I/O off the event loop'),
    Mutant('term_tagged_with_running_sync', _S,
           (('self._terms.append((self._sync_asked + 1,', 'self._terms.append((self._sync_asked,'),),
           (_SYNC + ".test_a_term_written_during_a_sync_is_durable_only_after_the_next",),
           'Disk I/O off the event loop'),
    # "A leader that heard from no one"
    Mutant('copy_claims_held_match', _S,
           (('{**msg, "success": True, "matchIndex": match, "prevLogIndex": match}', '{**msg, "success": True}'),),
           (_SYNC + ".test_a_copy_claims_nothing_acknowledged_in_an_earlier_term", _SYNC + ".test_a_follower_replies_only_once_its_sync_is_done", _SYNC + ".test_a_leader_stays_while_its_followers_disks_stall",),
           'A leader that heard from no one'),
    Mutant('acked_when_made', _S,
           (('                s.transport.send(to, {**msg, "success": True, "matchIndex": match, "prevLogIndex": match})\n        s._hold(send)\n', '                s.transport.send(to, {**msg, "success": True, "matchIndex": match, "prevLogIndex": match})\n        if msg["type"] == "InstallSnapshotReply" or msg["success"]:\n            s._acked = (msg["term"], msg["matchIndex"])\n        s._hold(send)\n'),),
           (_SYNC + ".test_a_follower_replies_only_once_its_sync_is_done", _SYNC + ".test_a_leader_stays_while_its_followers_disks_stall", _SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent",),
           'A leader that heard from no one'),
    Mutant('copy_any_term', _S,
           (('if (held and msg["term"] == s._durable_term', 'if (held'),),
           (_SYNC + ".test_a_follower_sends_no_copy_in_a_term_not_on_its_disk", _SYNC + ".test_a_snapshot_answers_copy_is_kept_to_its_disk",),
           'A leader that heard from no one'),
    # "A learner lost to a dead connection"
    Mutant('backoff_reset_on_connect', _T,
           (('if opened and loop.time() - opened >= self.t.backoff_max:', 'if opened:'),),
           (_TR + ".test_a_listener_that_closes_at_once_is_dialed_ever_less_often",),
           'A learner lost to a dead connection'),
    Mutant('no_wake_on_close', _T,
           (('                closed.add_done_callback(lambda _: self.wake.set())\n', ''),),
           (_TR + ".test_a_listener_that_closes_at_once_is_dialed_ever_less_often",),
           'A learner lost to a dead connection'),
    # "A peer that lost power"
    Mutant('no_boot_redial', _T,
           (('                    peer.redial()\n                peer.boot = boot', '                    pass\n                peer.boot = boot'),),
           (_TR + ".test_a_peer_restarted_behind_a_connection_that_never_closed_gets_every_message",),
           'A peer that lost power'),
    Mutant('boot_redial_on_first_hello', _T,
           (('if peer.boot is not None and boot != peer.boot:', 'if boot != peer.boot:'),),
           (_TR + ".test_a_peer_that_answers_is_not_dialed_again", _TR + ".test_peers_that_did_not_restart_dial_each_other_once",),
           'A peer that lost power'),
    Mutant('boot_redial_on_every_hello', _T,
           (('if peer.boot is not None and boot != peer.boot:', 'if True:'),),
           (_SYNC + ".test_a_follower_read_waits_for_the_snapshot_it_was_answered_from", _SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs", _TR + ".test_a_peer_cut_off_by_a_silent_path_is_dialed_again", _TR + ".test_a_peer_that_answers_is_not_dialed_again", _TR + ".test_a_peer_whose_way_back_went_silent_is_told_to_dial_again", _TR + ".test_peers_that_did_not_restart_dial_each_other_once",),
           'A peer that lost power'),
    Mutant('stale_never_reset', _T,
           (('                self.stale = False\n                async with', '                async with'),),
           (_SYNC + ".test_a_follower_read_waits_for_the_snapshot_it_was_answered_from", _SYNC + ".test_a_learner_catches_up_with_a_leader_restarted_after_a_power_cut", _SYNC + ".test_a_server_taking_a_snapshot_on_a_slow_disk_does_not_look_silent", _TR + ".test_a_peer_cut_off_by_a_silent_path_is_dialed_again", _TR + ".test_a_peer_restarted_behind_a_connection_that_never_closed_gets_every_message", _TR + ".test_a_peer_that_never_answers_is_dialed_again_once_a_silence", _TR + ".test_a_peer_that_restarted_while_this_one_was_idle_gets_every_message", _TR + ".test_a_peer_whose_way_back_went_silent_is_told_to_dial_again", _TR + ".test_a_restarted_peer_is_reconnected_and_a_bounded_queue_drops_the_oldest",),
           'A peer that lost power'),
    Mutant('no_wake_on_redial', _T,
           (('        self.stale = True\n        self.wake.set()', '        self.stale = True'),),
           (_TR + ".test_a_peer_restarted_behind_a_connection_that_never_closed_gets_every_message",),
           'A peer that lost power'),
    Mutant('no_drain_abort', _T,
           (('            self.draining.transport.abort()', '            pass'),),
           (_TR + ".test_a_redial_cuts_off_a_write_that_cannot_drain",),
           'A peer that lost power'),
    # "Connections a dead peer left"
    Mutant('no_old_connection_cancel', _T,
           (('other.cancel()  # its finally closes it and forgets it', 'pass  # its finally closes it and forgets it'),),
           (_TR + ".test_connections_left_by_a_peer_before_it_restarted_are_closed",),
           'Connections a dead peer left'),
    Mutant('cancel_every_earlier_connection', _T,
           (('if b is not None and b != boot:', 'if True:'),),
           (_TR + ".test_connections_left_by_a_peer_before_it_restarted_are_closed",),
           'Connections a dead peer left'),
    Mutant('no_forgetting_in_cleanup', _T,
           (('                mine.pop(task, None)', '                pass'),),
           (_TR + ".test_connections_left_by_a_peer_before_it_restarted_are_closed",),
           'Connections a dead peer left'),
    Mutant('cancel_on_hello_without_boot', _T,
           (('            if type(boot) is int:\n                for other, b', '            if True:\n                for other, b'),),
           (_TR + ".test_connections_left_by_a_peer_before_it_restarted_are_closed",),
           'Connections a dead peer left'),
    # "A path that drops packets"
    Mutant('clock_started_when_queued', _T,
           (('        if msg.get("type") in _ANSWERED:\n            peer.asks = True', '        if msg.get("type") in _ANSWERED:\n            peer.asks = True\n            if peer.unanswered is None:\n                peer.unanswered = asyncio.get_running_loop().time()'),),
           (_TR + ".test_a_peer_that_is_down_between_slow_redials_is_not_silent",),
           'A path that drops packets'),
    Mutant('request_flag_never_cleared', _T,
           (('                    self.asks = False\n', ''),),
           (_TR + ".test_a_peer_that_answered_or_went_away_is_not_reported_silent",),
           'A path that drops packets'),
    # "A snapshot repeated without its text"
    Mutant("repeat_dropped", _T, ((_STRIP, "return"),),
           (_RESEND, _SYNC + ".test_a_leader_keeps_a_server_taking_a_snapshot_on_a_slow_disk_in_touch"),
           "A snapshot repeated without its text"),
    Mutant("repeat_keeps_text", _T, ((_STRIP, "pass"),), (_RESEND,), "A snapshot repeated without its text"),
    Mutant("repeat_keeps_done", _T, ((_STRIP, 'msg = {**msg, "data": ""}'),), (_RESEND,),
           "A snapshot repeated without its text"),
    Mutant("repeat_restarts_interval", _T,
           (("            else:\n                peer.snap_sent = (key, now, peer.connects)",
             "            if True:\n                peer.snap_sent = (key, now, peer.connects)"),),
           (_RESEND,), "A snapshot repeated without its text"),
    # "A new server's first answers on a slow disk"
    Mutant("patience_one", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 1"),),
           (_SLOW_NEW, _REPLAY), _NEW_SLOW),  # the unit tests count to CATCH_UP_PATIENCE, whatever it is
    Mutant("patience_nine", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 9"),), (_REPLAY,), _NEW_SLOW),
    Mutant("patience_eleven", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 11"),), (_REPLAY,), _NEW_SLOW),
    Mutant("stalls_never_reset", _N, (("            c.stalls = 0\n        else:", "            pass\n        else:"),),
           (_PATIENT, _IN_PIECES), _NEW_SLOW),
    Mutant("pieces_not_progress", _N, (("if match > c.checked or c.pieces:", "if match > c.checked:"),),
           (_IN_PIECES,), _NEW_SLOW),
    Mutant("copy_is_progress", _N, (("if match > c.checked or c.pieces:", "if match >= c.checked or c.pieces:"),),
           (_PATIENT, _IN_PIECES, _SLOW_NEW), _NEW_SLOW),
    Mutant("never_given_up", _N, (("if c.stalls >= CATCH_UP_PATIENCE:", "if False:"),),
           (_PATIENT, _IN_PIECES, _SLOW_NEW), _NEW_SLOW),
    # "A follower whose disk hung"
    Mutant("copy_limit_ignored", _S, (("        if (held and s.copy_limit is not None and s._sync_running",
                                       "        if (False and s.copy_limit is not None and s._sync_running"),),
           (_HUNG,), _HUNG_SEC),
    Mutant("sync_start_unrecorded", _S, (("        self._sync_started = loop.time()\n", ""),),
           (_HUNG,), _HUNG_SEC),
    Mutant("withheld_copy_sent", _S, (("            s.copies_withheld += 1\n        elif (held", "            s.copies_withheld += 1\n        if (held"),),
           (_HUNG,), _HUNG_SEC),
    Mutant("sync_age_never_reset", _S, (("        self._sync_started = loop.time()\n",
                                         "        self._sync_started = self._sync_started or loop.time()\n"),),
           (_SLOW_OK,), _HUNG_SEC),
    Mutant("copy_limit_off_by_default", _S, (("        copy_limit: Optional[float] = 5.0,", "        copy_limit: Optional[float] = None,"),),
           (_LIMIT_VALID,), _HUNG_SEC),
)
