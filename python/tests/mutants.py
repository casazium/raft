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
_LEADER_HUNG = _SYNC + ".test_a_leader_whose_disk_hung_gives_way_to_another"
_LEADER_SLOW = _SYNC + ".test_a_leader_on_a_slow_disk_that_works_keeps_its_term"
_LEADER_IDLE = _SYNC + ".test_a_leader_idle_past_the_limit_after_a_sync_keeps_its_term"
_WITHHELD_UNIT = _SYNC + ".test_past_the_limit_every_message_sent_at_once_is_withheld_and_not_before"
_LEADER_HUNG_SEC = "A leader whose disk hung"
_SNAP_BAD = _STO + ".test_a_snapshot_record_that_is_not_json_changes_nothing"
_SNAP_OK = _STO + ".test_a_snapshot_record_is_written_as_the_checkpoint_of_the_folded_state"
_SNAP_NEXT = _STO + ".test_the_next_checkpoint_is_made_from_the_state_a_snapshot_record_left"
_ONE_ENC = "One encoding per snapshot"
_STAY = "tests.test_client.ConnTest.test_a_retry_that_names_no_other_server_stays_on_the_same_one"
_TIMING = "Coverage that varied by timing"
_MOVE = "tests.test_client.ConnTest.test_an_answer_that_may_mean_a_lost_leader_moves_the_client_to_the_next_server"
_MOVES = "Answers that move the client on"
_UM = "tests.test_transport.UntilMovingTest"
_PACED = "A catch-up test paced by the machine"
_RACE = "Race paths, reached directly"
_KEPT = "A transfer kept through compaction"
_LC = "tests.test_server_paths.LoopClosedTest."
_COV = "Measured coverage"
_SET = "Settings that cannot work"
_PRO = "Leases sized by what each server promised"
_PAUSE = "Retry pauses, counted"
_PT = "tests.test_client.ConnTest.test_the_client_pauses_before_each_retry_but_not_a_first_redirect"
_PT2 = "tests.test_client.ConnTest.test_redirects_are_counted_per_call_and_every_failed_attempt_pauses"
_ASK = "Follower reads asked again"
_REF = "Refused reads told"
_CHK = "A record checked before it is folded"
_KEP = "A promise kept across a change of settings"
_LP = "tests.test_server.LeasePromiseTest."
_PW = "tests.test_wire.WireTest.test_a_promise_is_a_duration_and_may_be_left_out"
_CFG = "tests.test_config.CheckConfigTest."
_LCIP = "tests/local_ci.py"
_LCI = "tests.test_local_ci."
_LCS = "Local CI runs"
_DROP = "Catch-ups dropped by a leader leaving office"
_NP = "tests.test_node_paths."
_SP = "tests.test_server_paths.ServerPathsTest."
_RT = "tests.test_replay.ReplayToolTest."
_R = "raft_kv/replay.py"
_LIN = "tests.test_linearizability.HandBuilt."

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
    # The given-up unit test runs a silent server on its own clock (DECISIONS.md, "The catch-up limit, on the clock").
    Mutant("patience_one", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 1"),),
           (_PATIENT, _SLOW_NEW, _REPLAY), _NEW_SLOW),
    Mutant("patience_nine", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 9"),), (_PATIENT, _REPLAY), _NEW_SLOW),
    Mutant("patience_eleven", _N, (("CATCH_UP_PATIENCE = 10", "CATCH_UP_PATIENCE = 11"),), (_PATIENT, _REPLAY), _NEW_SLOW),
    Mutant("stalls_never_reset", _N, (("            c.stalls = 0\n        else:", "            pass\n        else:"),),
           (_PATIENT, _IN_PIECES), _NEW_SLOW),
    Mutant("pieces_not_progress", _N, (("if match > c.checked or c.pieces:", "if match > c.checked:"),),
           (_IN_PIECES,), _NEW_SLOW),
    Mutant("copy_is_progress", _N, (("if match > c.checked or c.pieces:", "if match >= c.checked or c.pieces:"),),
           (_PATIENT, _IN_PIECES, _SLOW_NEW), _NEW_SLOW),
    Mutant("never_given_up", _N, (("if c.stalls >= CATCH_UP_PATIENCE:", "if False:"),),
           (_PATIENT, _IN_PIECES, _SLOW_NEW), _NEW_SLOW),
    # "A follower whose disk hung"
    Mutant("copy_limit_ignored", _S, (("        if held and s._disk_hung():", "        if False and s._disk_hung():"),),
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
    # "A leader whose disk hung"
    Mutant("leader_hang_ignored", _S, (("        if kind in _SENT_AT_ONCE and s._disk_hung():",
                                        "        if False and s._disk_hung():"),),
           (_LEADER_HUNG,), _LEADER_HUNG_SEC),
    Mutant("leader_withheld_sent", _S, (("            s.sends_withheld += 1\n            return\n",
                                         "            s.sends_withheld += 1\n"),),
           (_LEADER_HUNG,), _LEADER_HUNG_SEC),
    Mutant("leader_withheld_uncounted", _S, (("            s.sends_withheld += 1\n", ""),),
           (_LEADER_HUNG,), _LEADER_HUNG_SEC),
    Mutant("hang_without_age", _S, (("                and self._loop.time() - self._sync_started > self.copy_limit)",
                                     "                )"),),
           (_LEADER_SLOW, _SLOW_OK), _LEADER_HUNG_SEC),
    Mutant("hang_without_a_running_sync", _S, (("        return (self.copy_limit is not None and self._sync_running\n",
                                                "        return (self.copy_limit is not None\n"),),
           (_LEADER_IDLE,), _LEADER_HUNG_SEC),
    Mutant("every_message_withheld", _S, (("        if kind in _SENT_AT_ONCE and s._disk_hung():",
                                           "        if s._disk_hung():"),),
           (_HUNG,), _LEADER_HUNG_SEC),
    Mutant("only_append_entries_withheld", _S, (("        if kind in _SENT_AT_ONCE and s._disk_hung():",
                                                 '        if kind == "AppendEntries" and s._disk_hung():'),),
           (_WITHHELD_UNIT,), _LEADER_HUNG_SEC),
    Mutant("hung_at_three_limits", _S, (("self._loop.time() - self._sync_started > self.copy_limit)",
                                         "self._loop.time() - self._sync_started > 3 * self.copy_limit)"),),
           (_WITHHELD_UNIT,), _LEADER_HUNG_SEC),
    Mutant("hung_at_the_limit", _S, (("self._loop.time() - self._sync_started > self.copy_limit)",
                                      "self._loop.time() - self._sync_started >= self.copy_limit)"),),
           (_WITHHELD_UNIT,), _LEADER_HUNG_SEC),
    # "Measured coverage": one for each path the coverage tests were written for.
    Mutant("base36_zero_empty", _N, (('    if n == 0:\n        return "0"', '    if False:\n        return "0"'),),
           (_NP + "AccessorTest.test_base36_at_zero_and_across_a_digit",), _COV),
    Mutant("drain_never_clears", _N, (("        f = self._log_dirty_from\n        self._log_dirty_from = INF\n",
                                       "        f = self._log_dirty_from\n"),),
           (_NP + "AccessorTest.test_drain_log_changes_reports_the_lowest_index_once",), _COV),
    Mutant("compacted_term_answered", _N, (("        if index < base:\n            raise RuntimeError", "        if False:\n            raise RuntimeError"),),
           (_NP + "AccessorTest.test_a_term_asked_for_inside_the_snapshot_is_an_error",), _COV),
    Mutant("leader_follows_append", _N, (('            return self._reply_append({**m, "round": 0}, False)\n        if self._role == "leader":\n            return\n',
                                          '            return self._reply_append({**m, "round": 0}, False)\n'),),
           (_NP + "MisdirectedMessageTest.test_a_leader_ignores_append_entries_and_snapshots_from_its_own_term",), _COV),
    Mutant("leader_follows_snapshot", _N, (('            return self._reply_snapshot({**m, "round": 0}, 0, 0)\n        if self._role == "leader":\n            return\n',
                                            '            return self._reply_snapshot({**m, "round": 0}, 0, 0)\n'),),
           (_NP + "MisdirectedMessageTest.test_a_leader_ignores_append_entries_and_snapshots_from_its_own_term",), _COV),
    Mutant("timeout_now_to_learner", _N, (('if m["term"] != self._current_term or self._role == "leader" or not self._is_voter(self.id):',
                                           'if m["term"] != self._current_term or self._role == "leader":'),),
           (_NP + "MisdirectedMessageTest.test_timeout_now_to_a_server_that_is_not_a_voter_is_ignored",), _COV),
    Mutant("follower_answers_read_index", _N, (('or self._role != "leader" or frm not in', 'or frm not in'),),
           (_NP + "ReadIndexTest.test_a_read_index_from_an_old_term_or_to_a_follower_is_refused",), _COV),
    Mutant("refused_read_kept", _N, (('        if m["index"] is None:\n            self._follower_reads', '        if False:\n            self._follower_reads'),),
           (_NP + "ReadIndexTest.test_a_refused_follower_read_is_dropped_and_others_wait",), _COV),
    Mutant("empty_config_allowed", _N, (("if len(nxt) == 0 or any(", "if any("),),
           (_NP + "RefusalTest.test_change_config_refusals",), _COV),
    Mutant("unknown_voter_allowed", _N, (("if len(nxt) == 0 or any(v not in self._cluster for v in nxt):", "if len(nxt) == 0:"),),
           (_NP + "RefusalTest.test_change_config_refusals",), _COV),
    Mutant("add_existing_voter", _N, (("if self._is_voter(id) or id not in self._cluster:", "if id not in self._cluster:"),),
           (_NP + "RefusalTest.test_add_server_refusals",), _COV),
    Mutant("transfer_to_self", _N, (("if target == self.id or not self._is_voter(target):", "if not self._is_voter(target):"),),
           (_NP + "RefusalTest.test_transfer_leadership_refusals",), _COV),
    Mutant("next_index_advanced_unpipelined", _N, (("        if self._config.pipeline is not False:\n            self._next_index[peer] = nxt",
                                                    "        if True:\n            self._next_index[peer] = nxt"),),
           (_NP + "PipelineOffTest.test_a_leader_waits_for_each_answer_and_backs_off_one_step",), _COV),
    Mutant("backoff_below_match", _N, (('        backed = max(match + 1, min(nxt - 1, m["matchIndex"] + 1))', '        backed = min(nxt - 1, m["matchIndex"] + 1)'),),
           (_NP + "PipelineOffTest.test_a_leader_waits_for_each_answer_and_backs_off_one_step",), _COV),
    Mutant("gap_held_unpipelined", _N, (("                self._config.pipeline is not False\n                and prev_log_index > self._last_log_index()\n",
                                         "                prev_log_index > self._last_log_index()\n"),),
           (_NP + "PipelineOffTest.test_a_follower_refuses_a_gap_instead_of_holding_it",), _COV),
    Mutant("early_buffer_unbounded", _N, (("elif len(self._early) < self._config.max_entries_per_message:", "else:"),),
           (_NP + "EarlyMessageTest.test_at_most_max_entries_per_message_are_held",), _COV),
    Mutant("resend_without_backoff", _N, (("            if backed < nxt:", "            if True:"),),
           (_NP + "PipelineRefusalTest.test_a_refusal_that_would_not_move_next_index_back_sends_nothing",), _COV),
    Mutant("snapshot_offset_not_restarted", _N, (('if sent is not None and sent["offset"] >= len(sent["text"]):', "if False:"),),
           (_NP + "SnapshotResendTest.test_a_transfer_whose_every_piece_arrived_but_did_not_take_starts_again",), _COV),
    Mutant("snapshot_offset_reset_strict", _N, (('if sent is not None and sent["offset"] >= len(sent["text"]):', 'if sent is not None and sent["offset"] > len(sent["text"]):'),),
           (_NP + "SnapshotResendTest.test_a_transfer_whose_every_piece_arrived_but_did_not_take_starts_again",), _COV),
    Mutant("lease_without_send_time", _N, (("        if start is None or promise is None:\n            return -INF", "        if promise is None:\n            return -INF\n        if start is None:\n            start = 0"),),
           (_NP + "LeaseTest.test_answers_for_a_round_never_sent_grant_no_lease",), _COV),
    Mutant("catch_up_eleven_rounds", _N, (("if c.round >= 10:", "if c.round >= 11:"),),
           (_NP + "CatchUpTest.test_ten_slow_rounds_give_up",), _COV),
    Mutant("catch_up_end_frozen", _N, (("        c.end = self._last_log_index()\n", ""),),
           (_NP + "CatchUpTest.test_ten_slow_rounds_give_up",), _COV),
    Mutant("lease_from_time_zero", _N, (("        if start is None or promise is None:\n            return -INF", "        if start is None or promise is None:\n            return 0.0"),),
           (_NP + "LeaseTest.test_answers_for_a_round_never_sent_grant_no_lease",), _COV),
    Mutant("refused_promotion_uncounted", _N, (("            if not self._promote(frm):\n                self.stats.catch_up_aborts += 1",
                                                "            self._promote(frm)"),),
           (_NP + "CatchUpTest.test_a_server_caught_up_while_a_transfer_runs_is_not_promoted",), _COV),
    Mutant("bool_mark_counts", _ST, (('and type(v["synced"]) is int:', 'and isinstance(v["synced"], int):'),),
           (_STO + ".test_a_sync_mark_counts_only_when_it_is_one_synced_integer",), _COV),
    Mutant("fsync_fallback_lost", _ST, (("        except OSError:\n            pass  # not supported", "        except OSError:\n            return  # not supported"),),
           (_STO + ".test_full_sync_falls_back_to_fsync_where_the_file_system_refuses",), _COV),
    Mutant("sync_mode_unchecked", _ST, (("        if sync_mode not in SYNC_MODES:", "        if False:"),),
           (_STO + ".test_sync_mode_must_be_known",), _COV),
    Mutant("mark_with_extra_keys", _ST, (('if type(v) is dict and v.keys() == {"synced"} and type(v["synced"]) is int:',
                                          'if type(v) is dict and "synced" in v and type(v["synced"]) is int:'),),
           (_STO + ".test_a_sync_mark_counts_only_when_it_is_one_synced_integer",), _COV),
    Mutant("checkpoint_frames_unchecked", _ST, (("if len(payloads) != 1 or why is not None:", "if not payloads:"),),
           (_STO + ".test_a_damaged_checkpoint_refuses_to_open",), _COV),
    Mutant("sync_on_closed", _ST, (('saying so."""\n        if not self._open:', 'saying so."""\n        if False:'),),
           (_STO + ".test_sync_and_persist_on_storage_that_is_not_open_are_refused",), _COV),
    Mutant("request_on_closed_conn", "raft_kv/client.py", (("        if self.closed:\n            raise ConnectionError", "        if False:\n            raise ConnectionError"),),
           ("tests.test_client.ConnTest.test_a_request_in_flight_fails_when_the_server_hangs_up_and_later_ones_fail_at_once",), _COV),
    Mutant("client_without_addresses", "raft_kv/client.py", (("        if not addresses:", "        if False:"),),
           ("tests.test_client.ConnTest.test_a_client_needs_at_least_one_address",), _COV),
    Mutant("lin_unknown_kind_passes", "raft_kv/linearizability.py", (('    raise ValueError(f"unknown kind {kind!r}")', "    return True, state"),),
           (_LIN + "test_an_unknown_kind_is_refused",), _COV),
    Mutant("lin_inconclusive_lost", "raft_kv/linearizability.py", (("        if r is None:\n            inconclusive = True", "        if False:\n            inconclusive = True"),),
           (_LIN + "test_a_history_is_inconclusive_when_a_key_runs_out_of_budget_and_none_fails",), _COV),
    Mutant("transport_without_own_address", _T, (("        if id not in addresses:", "        if False:"),),
           (_TR + ".test_a_server_must_have_its_own_address",), _COV),
    Mutant("transport_reads_after_stop", _T, (("        if self._stopping:\n            writer.close()\n            return", "        if False:\n            writer.close()\n            return"),),
           (_TR + ".test_a_connection_whose_handler_runs_after_stop_is_closed_unread",), _COV),
    Mutant("zero_sessions_allowed", _S, (("        if max_sessions < 1:", "        if max_sessions < 0:"),),
           (_SP + "test_constructor_refusals",), _COV),
    Mutant("planted_bugs_in_a_server", _S, (("        if cfg.planted_bugs:", "        if False:"),),
           (_SP + "test_constructor_refusals",), _COV),
    Mutant("server_starts_twice", _S, (("if self._running or self._starting or self._stopped is not None or self.failure is not None:", "if self._starting or self._stopped is not None or self.failure is not None:"),),
           (_SP + "test_a_server_starts_once",), _COV),
    Mutant("failed_start_keeps_lock", _S, (("            self.storage.close()\n            if self._disk is not None:\n", "            if self._disk is not None:\n"),),
           (_SP + "test_a_start_that_cannot_listen_releases_the_directory",), _COV),
    Mutant("truncation_unsaid", _S, (("        if self.storage.truncated[0]:", "        if False:"),),
           (_SP + "test_a_torn_log_tail_is_cut_and_said_so_at_start",), _COV),
    Mutant("server_unknown_voter", _S, (("        if unknown:", "        if False:"),),
           (_SP + "test_membership_calls_name_known_servers",), _COV),
    Mutant("server_add_unknown", _S, (('        if id not in self.addresses:\n            raise ValueError(f"no address for {id}")',
                                       '        if False:\n            raise ValueError(f"no address for {id}")'),),
           (_SP + "test_membership_calls_name_known_servers",), _COV),
    Mutant("change_after_caller_gave_up", _S, (("            if fut.done():\n                return\n            placed = self._node().change_config(",
                                                "            if False:\n                return\n            placed = self._node().change_config("),),
           (_SP + "test_a_change_whose_caller_gave_up_before_it_ran_is_not_made",), _COV),
    Mutant("batch_error_swallowed", _S, (("            self._fail(e)\n            return\n        if len(self._inbox) < INBOX_MAX:",
                                          "            return\n        if len(self._inbox) < INBOX_MAX:"),),
           (_SP + "test_an_error_inside_a_batch_stops_the_server",), _COV),
    Mutant("enqueue_after_stop", _S, (("        if not self._running:\n            return\n        self._inbox.append(fn)",
                                       "        self._inbox.append(fn)"),),
           (_SP + "test_a_message_that_arrives_after_stop_is_dropped",), _COV),
    Mutant("cancelled_request_failed_again", "raft_kv/client.py", (("                if not fut.done():\n                    fut.set_exception(err)",
                                                                  "                if True:\n                    fut.set_exception(err)"),),
           ("tests.test_client.ConnTest.test_a_request_cancelled_as_the_connection_closes_does_not_strand_the_others",), _COV),
    Mutant("full_inbox_never_waits", _S, (("            self._room.clear()", "            pass"),),
           (_SP + "test_a_full_inbox_holds_the_transport_until_it_has_room",), _COV),
    Mutant("timed_out_read_drops_all", _S, (("            if r.fut is fut:\n                del self._reads[t]", "            if True:\n                del self._reads[t]"),),
           (_SP + "test_timeouts_drop_what_was_waiting",), _COV),
    Mutant("query_without_query", _S, (('    if not hasattr(sm, "query"):', "    if False:"),),
           ("tests.test_server_paths.QueryTest.test_a_state_machine_without_query_refuses_queries",), _COV),
    Mutant("replay_header_unchecked", _R, (('    if head[0] != "new":', "    if False:"),),
           (_RT + "test_each_kind_of_bad_recording_is_named",), _COV),
    Mutant("replay_unknown_input", _R, (("        if method is None:", "        if False:"),),
           (_RT + "test_each_kind_of_bad_recording_is_named",), _COV),
    Mutant("replay_exact_encoder_skipped", _R, (("        if got != want:\n            got = jsjson.dumps(event)\n            if got != want:",
                                                 "        if got != want:\n            if got != want:"),),
           (_RT + "test_a_float_the_fast_encoder_writes_differently_still_matches",), _COV),
    Mutant("replay_exit_always_zero", _R, (("    return 1 if failed else 0", "    return 0"),),
           (_RT + "test_the_command_line_totals_and_fails_on_a_mismatch", _RT + "test_run_as_a_program_its_exit_status_says_whether_all_replayed"), _COV),
    Mutant("replay_failures_unlimited", _R, (("if len(failed) <= a.max_failures:", "if True:"),),
           (_RT + "test_the_command_line_totals_and_fails_on_a_mismatch",), _COV),
    Mutant("replay_finds_every_file", _R, (('f.endswith((".jsonl", ".jsonl.gz"))', "True"),),
           (_RT + "test_find_walks_directories_and_keeps_files_named",), _COV),
    Mutant("bool_is_a_number", "raft_kv/jsjson.py", (("    if isinstance(x, bool):", "    if False:"),),
           ("tests.test_jsjson.JsJsonTest.test_refuses_what_json_cannot_hold",), _COV),
    Mutant("pick_from_nothing", "raft_kv/rng.py", (("        if len(items) == 0:", "        if False:"),),
           ("tests.test_rng.RngTest.test_chance_at_its_edges_and_pick_from_nothing",), _COV),
    Mutant("chance_inverted", "raft_kv/rng.py", (("        return self.float() < p", "        return self.float() > p"),),
           ("tests.test_rng.RngTest.test_matches_typescript", "tests.test_rng.RngTest.test_chance_at_its_edges_and_pick_from_nothing"), _COV),
    Mutant("catch_up_drop_uncounted_new_term", _N, (("        self._campaign_by_transfer = False\n        self._drop_catch_up()", "        self._campaign_by_transfer = False\n        self._catch_up = None"),),
           (_NP + "CatchUpTest.test_a_catch_up_ended_by_the_leader_leaving_office_is_counted_as_dropped_and_only_then",), _DROP),
    Mutant("catch_up_drop_uncounted_step_down", _N, (("        self._transfer_target = None\n        self._drop_catch_up()\n        self._snapshot_sent.clear()", "        self._transfer_target = None\n        self._catch_up = None\n        self._snapshot_sent.clear()"),),
           (_NP + "CatchUpTest.test_a_catch_up_ended_by_the_leader_leaving_office_is_counted_as_dropped_and_only_then",), _DROP),
    Mutant("catch_up_drop_counted_without_one", _N, (("        if self._catch_up is not None:\n            self._catch_up = None\n            self.stats.catch_up_drops += 1", "        if True:\n            self._catch_up = None\n            self.stats.catch_up_drops += 1"),),
           (_NP + "CatchUpTest.test_a_catch_up_ended_by_the_leader_leaving_office_is_counted_as_dropped_and_only_then",), _DROP),
    # Local CI runs: tests/local_ci.py posts commit statuses, so the faults that matter most are those that would post a success it did not see.
    Mutant("local_ci_mypy_exit_ignored", _LCIP, (("step(\"mypy\", code == 0,", "step(\"mypy\", True,"),),
           (_LCI + "RunAllTest.test_each_failing_step_fails_the_run",), _LCS),
    Mutant("local_ci_suite_verdict_ignored", _LCIP, (("step(name, s is not None and s.ok, note)", "step(name, s is not None, note)"),),
           (_LCI + "RunAllTest.test_each_failing_step_fails_the_run",), _LCS),
    Mutant("local_ci_build_exit_ignored", _LCIP, (("step(\"build\", code == 0 and len(wheels) == 1,", "step(\"build\", len(wheels) == 1,"),),
           (_LCI + "RunAllTest.test_a_build_without_exactly_one_wheel_stops_before_the_wheel_suites",), _LCS),
    Mutant("local_ci_two_wheels_accepted", _LCIP, (("step(\"build\", code == 0 and len(wheels) == 1,", "step(\"build\", code == 0 and len(wheels) >= 1,"),),
           (_LCI + "RunAllTest.test_a_build_without_exactly_one_wheel_stops_before_the_wheel_suites",), _LCS),
    Mutant("local_ci_venv_failure_ignored", _LCIP, (("        if code != 0:\n            step(name, False, \"could not make", "        if False:\n            step(name, False, \"could not make"),),
           (_LCI + "RunAllTest.test_a_venv_that_cannot_be_made_fails_its_wheel_suite",), _LCS),
    Mutant("local_ci_pip_failure_ignored", _LCIP, (("        if code == 0:\n            code, _ = sh([wpy, \"-m\", \"pip\"", "        if code == 0:\n            _, _ = sh([wpy, \"-m\", \"pip\""),),
           (_LCI + "RunAllTest.test_a_wheel_that_will_not_install_fails_its_suite",), _LCS),
    Mutant("local_ci_wheel_suite_not_isolated", _LCIP, (("suite(name, wpy, outside, os.path.join(logs, f\"wheel-tests-{v}.log\"), True)", "suite(name, wpy, outside, os.path.join(logs, f\"wheel-tests-{v}.log\"), False)"),),
           (_LCI + "RunAllTest.test_every_step_passing_is_a_pass",), _LCS),
    Mutant("local_ci_suites_in_the_checkout", _LCIP, (("suite(f\"tests, Python {v}\", python, py,", "suite(f\"tests, Python {v}\", python, HERE,"),),
           (_LCI + "RunAllTest.test_every_step_passing_is_a_pass",), _LCS),
    Mutant("local_ci_mypy_in_the_checkout", _LCIP, (("os.path.join(work, \"mypy\")], py,", "os.path.join(work, \"mypy\")], HERE,"),),
           (_LCI + "RunAllTest.test_every_step_passing_is_a_pass",), _LCS),
    Mutant("local_ci_export_runs_on", _LCIP, (("    if not step(\"export\", why is None, why or", "    step(\"export\", why is None, why or"), ("{commit[:7]} into a temporary directory\"):\n        return report", "{commit[:7]} into a temporary directory\")\n    if False:\n        return report"),),
           (_LCI + "RunAllTest.test_a_failed_export_runs_nothing",), _LCS),
    Mutant("local_ci_exports_head", _LCIP, (("[\"git\", \"archive\", commit, \"python\"]", "[\"git\", \"archive\", \"HEAD\", \"python\"]"),),
           (_LCI + "ExportTest.test_the_commit_asked_for_is_the_one_exported",), _LCS),
    Mutant("local_ci_empty_archive_accepted", _LCIP, (("if archive.returncode != 0 or not archive.stdout:", "if archive.returncode != 0:"),),
           (_LCI + "ExportTest.test_each_failure_is_named",), _LCS),
    Mutant("local_ci_untar_failure_ignored", _LCIP, (("return None if untar.returncode == 0 else", "return None if True else"),),
           (_LCI + "ExportTest.test_each_failure_is_named",), _LCS),
    Mutant("local_ci_exit_status_ignored", _LCIP, (("word == \"OK\" and returncode == 0 and int(ran[-1]) > 0", "word == \"OK\" and int(ran[-1]) > 0"),),
           (_LCI + "ReadSuiteTest.test_ok_needs_a_zero_exit_and_at_least_one_test",), _LCS),
    Mutant("local_ci_no_tests_is_ok", _LCIP, (("word == \"OK\" and returncode == 0 and int(ran[-1]) > 0", "word == \"OK\" and returncode == 0"),),
           (_LCI + "ReadSuiteTest.test_ok_needs_a_zero_exit_and_at_least_one_test",), _LCS),
    Mutant("local_ci_first_verdict", _LCIP, (("word, detail = verdicts[-1]", "word, detail = verdicts[0]"),),
           (_LCI + "ReadSuiteTest.test_the_last_verdict_counts",), _LCS),
    Mutant("local_ci_no_steps_is_ok", _LCIP, (("return bool(self.steps) and all(s.ok for s in self.steps)", "return all(s.ok for s in self.steps)"),),
           (_LCI + "PostTest.test_a_failing_run_is_never_posted",), _LCS),
    Mutant("local_ci_one_step_is_enough", _LCIP, (("return bool(self.steps) and all(s.ok for s in self.steps)", "return bool(self.steps) and any(s.ok for s in self.steps)"),),
           (_LCI + "PostTest.test_a_failing_run_is_never_posted",), _LCS),
    Mutant("local_ci_nan_timeout_accepted", _LCIP, (("math.isfinite(a.timeout) and a.timeout > 0", "a.timeout > 0"),),
           (_LCI + "MainTest.test_usage_errors_exit_2",), _LCS),
    Mutant("local_ci_version_unchecked", _LCIP, (("if r.returncode != 0 or not _VERSION.match(v):", "if r.returncode != 0:"),),
           (_LCI + "MainTest.test_usage_errors_exit_2",), _LCS),
    Mutant("local_ci_same_version_twice", _LCIP, (("        if len(set(versions)) != len(versions):", "        if False:"),),
           (_LCI + "MainTest.test_usage_errors_exit_2",), _LCS),
    Mutant("local_ci_no_github_check", _LCIP, (("            if not on_github(repo, commit):", "            if False:"),),
           (_LCI + "MainTest.test_posting_needs_the_commit_on_github_before_the_run",), _LCS),
    Mutant("local_ci_any_sha_on_github", _LCIP, (("return r.returncode == 0 and r.stdout.strip() == commit", "return r.returncode == 0"),),
           (_LCI + "OriginTest.test_on_github_asks_for_the_commit_and_wants_it_back",), _LCS),
    Mutant("local_ci_main_posts_a_failure", _LCIP, (("    if not report.ok:\n        print(f\"FAILED", "    if False:\n        print(f\"FAILED"),),
           (_LCI + "MainTest.test_a_failing_run_exits_1_and_posts_nothing",), _LCS),
    Mutant("local_ci_post_guard_removed", _LCIP, (("    if not report.ok:\n        raise ValueError", "    if False:\n        raise ValueError"),),
           (_LCI + "PostTest.test_a_failing_run_is_never_posted",), _LCS),
    Mutant("local_ci_refused_post_passes", _LCIP, (("    if r.returncode != 0:\n        raise RuntimeError", "    if False:\n        raise RuntimeError"),),
           (_LCI + "PostTest.test_a_refused_post_is_an_error",), _LCS),
    Mutant("local_ci_logs_never_removed", _LCIP, (("    if not a.logs:\n        shutil.rmtree(logs, ignore_errors=True)\n", ""),),
           (_LCI + "MainTest.test_logs_are_kept_on_failure_and_removed_on_success",), _LCS),
    Mutant("local_ci_logs_always_removed", _LCIP, (("    if not report.ok:\n        print(", "    shutil.rmtree(logs, ignore_errors=True)\n    if not report.ok:\n        print("),),
           (_LCI + "MainTest.test_logs_are_kept_on_failure_and_removed_on_success",), _LCS),
    Mutant("local_ci_timeout_kills_only_child", _LCIP, (("                os.killpg(p.pid, signal.SIGKILL)", "                p.kill()"),),
           (_LCI + "ShTest.test_a_timeout_kills_the_group_and_keeps_what_was_written",), _LCS),
    Mutant("local_ci_verdict_cut", _LCIP, (("    return f\"{head}{versions[:max(room, 0)]}; {verdict}\"[:DESCRIPTION_MAX]", "    return text[:DESCRIPTION_MAX]"),),
           (_LCI + "DescribeTest.test_never_longer_than_github_keeps_and_the_verdict_is_never_cut",), _LCS),
    # "One encoding per snapshot"
    Mutant("snapshot_folded_in_place", _ST, (('None if self._state is None else {**self._state, "log": list(self._state["log"])}', "self._state"),),
           (_SNAP_BAD,), _ONE_ENC),
    Mutant("snapshot_log_shared", _ST, (('"log": list(self._state["log"])}', '"log": self._state["log"]}'),),
           (_SNAP_BAD,), _ONE_ENC),
    Mutant("snapshot_counted_before_encoding", _ST, (("""            frame = encode_frame(_dumps({"node": self.node_id, "state": state}))
            self.writes += 1
""", """            self.writes += 1
            frame = encode_frame(_dumps({"node": self.node_id, "state": state}))
"""),),
           (_SNAP_BAD,), _ONE_ENC),
    Mutant("checkpoint_of_the_record", _ST, (('_dumps({"node": self.node_id, "state": state})', '_dumps({"node": self.node_id, "state": record})'),),
           (_SNAP_OK,), _ONE_ENC),
    Mutant("snapshot_state_not_kept", _ST, (("            self._state = state\n", ""),),
           (_SNAP_NEXT,), _ONE_ENC),
    Mutant("log_write_counted_before_fold", _ST, (("""            self._state = _fold(self._state, record)  # a ValueError, changing nothing, if it does not meet the log
            self.writes += 1
""", """            self.writes += 1
            self._state = _fold(self._state, record)
"""),),
           (_STO + ".test_a_record_that_is_not_json_changes_nothing",), _ONE_ENC),
    Mutant("log_folded_before_encoding", _ST, (("""            frame = encode_frame(_dumps(record))
            self._state = _fold(self._state, record)  # a ValueError, changing nothing, if it does not meet the log
""", """            self._state = _fold(self._state, record)
            frame = encode_frame(_dumps(record))
"""),),
           (_STO + ".test_a_record_that_is_not_json_changes_nothing",), _ONE_ENC),
    Mutant("log_size_before_fold", _ST, (("""            frame = encode_frame(_dumps(record))
            self._state = _fold(self._state, record)  # a ValueError, changing nothing, if it does not meet the log
            self.writes += 1
            self._size += len(frame)
""", """            frame = encode_frame(_dumps(record))
            self._size += len(frame)
            self._state = _fold(self._state, record)
            self.writes += 1
"""),),
           (_STO + ".test_a_record_that_is_not_json_changes_nothing",), _ONE_ENC),
    Mutant("snapshot_rest_unchecked", _ST, (('            _dumps({k: v for k, v in record.items() if k != "snapshot"})\n', ""),),
           (_STO + ".test_a_snapshot_record_with_parts_that_are_not_json_changes_nothing",), _ONE_ENC),
    # "Coverage that varied by timing"
    Mutant("held_answer_to_a_done_future", _S, (("""        def settle() -> None:
            if fut.done():
                return
""", """        def settle() -> None:
"""),),
           (_SYNC + ".test_an_answer_held_for_a_sync_is_dropped_if_its_caller_gave_up_meanwhile",), _TIMING),
    Mutant("drop_takes_the_whole_index", _S, (("            if kept:\n                self._proposals[i] = kept", "            if False:\n                self._proposals[i] = kept"),),
           (_SYNC + ".test_a_dropped_proposal_leaves_others_at_its_index_waiting",), _TIMING),
    Mutant("drop_keeps_its_own", _S, (("            kept = [p for p in ps if p.fut is not fut]", "            kept = list(ps)"),),
           (_SYNC + ".test_a_dropped_proposal_leaves_others_at_its_index_waiting",), _TIMING),
    Mutant("every_retry_moves_on", "raft_kv/client.py", (('            if kind in ("NotLeader", "ServerStopped", "OutcomeUnknown"):', "            if True:"),),
           (_STAY,), _TIMING),
    Mutant("proposal_lost_not_retried", "raft_kv/client.py", (('_RETRY = {"NotLeader", "ProposalLost", ', '_RETRY = {"NotLeader", '),),
           (_STAY,), _TIMING),
    # "Answers that move the client on"
    Mutant("outcome_unknown_stays", "raft_kv/client.py", (('            if kind in ("NotLeader", "ServerStopped", "OutcomeUnknown"):', '            if kind in ("NotLeader", "ServerStopped"):'),),
           (_MOVE,), _MOVES),
    Mutant("server_stopped_stays", "raft_kv/client.py", (('            if kind in ("NotLeader", "ServerStopped", "OutcomeUnknown"):', '            if kind in ("NotLeader", "OutcomeUnknown"):'),),
           (_MOVE,), _MOVES),
    Mutant("not_leader_stays", "raft_kv/client.py", (('            if kind in ("NotLeader", "ServerStopped", "OutcomeUnknown"):', '            if kind in ("ServerStopped", "OutcomeUnknown"):'),),
           (_MOVE,), _MOVES),
    Mutant("redirect_to_itself", "raft_kv/client.py", (('            if kind == "NotLeader" and isinstance(addr, list) and len(addr) == 2 and tuple(addr) != target:', '            if kind == "NotLeader" and isinstance(addr, list) and len(addr) == 2:'),),
           (_MOVE,), _MOVES),
    Mutant("named_leader_ignored", "raft_kv/client.py", (('            if kind == "NotLeader" and isinstance(addr, list) and len(addr) == 2 and tuple(addr) != target:', '            if False:'),),
           (_MOVE,), _MOVES),
    Mutant("move_on_to_the_same_server", "raft_kv/client.py", (("        if nxt == failed:\n", "        if False:\n"),),
           (_MOVE,), _MOVES),
    Mutant("stays_on_a_dead_server", "raft_kv/client.py", (("""            except (OSError, ConnectionError, TimeoutError):
                self._next_target(target)
""", """            except (OSError, ConnectionError, TimeoutError):
"""),),
           ("tests.test_client.ConnTest.test_a_server_that_cannot_be_reached_moves_the_client_on",), _MOVES),
    Mutant("moved_on_twice", "raft_kv/client.py", (("        if self._target != failed:\n            return", "        if False:\n            return"),),
           ("tests.test_client.ConnTest.test_two_calls_failing_at_one_server_move_the_client_on_once",), _MOVES),
    Mutant("malformed_address_followed", "raft_kv/client.py", (("isinstance(addr, list) and len(addr) == 2 and tuple(addr) != target", "isinstance(addr, list) and tuple(addr) != target"),),
           (_MOVE,), _MOVES),
    # "A catch-up test paced by the machine"
    Mutant("until_moving_never_stalls", "tests/test_transport.py", (("        elif now - last_change > stall:", "        elif False:"),),
           (_UM + ".test_it_fails_when_progress_stops",), _PACED),
    Mutant("until_moving_ignores_progress", "tests/test_transport.py", (("            last, last_change = p, now\n", "            last = p\n"),),
           (_UM + ".test_it_returns_when_the_condition_holds_and_waits_past_the_stall_while_moving",), _PACED),
    Mutant("until_moving_no_timeout", "tests/test_transport.py", (("        if now - start > timeout:", "        if False:"),),
           (_UM + ".test_it_fails_at_the_timeout_even_while_progressing",), _PACED),
    Mutant("until_moving_condition_ignored", "tests/test_transport.py", (("    while not cond():\n        now = loop.time()", "    while True:\n        now = loop.time()"),),
           (_UM + ".test_it_returns_when_the_condition_holds_and_waits_past_the_stall_while_moving",), _PACED),
    Mutant("until_moving_stall_window_never_restarts", "tests/test_transport.py", (("            last, last_change = p, now\n", "            last_change = now\n"),),
           (_UM + ".test_it_fails_one_stall_window_after_progress_stops",), _PACED),
    Mutant("snapshot_transfer_restarts_on_every_newer_snapshot", _N,
           (('        if sent is None or (sent["snapshot"] is not current and sent["offset"] == 0):', '        if sent is None or sent["snapshot"] is not current:'),),
           (_PIECES + "test_a_transfer_under_way_keeps_its_snapshot_when_the_leader_compacts", _REPLAY), _KEPT),
    Mutant("snapshot_never_installs", _N,
           (('            data = json.loads("".join(got["parts"]))', '            data = json.loads("".join(got["parts"]) + "x")'),),
           (_SYNC + ".test_a_learner_catches_up_while_the_leader_compacts_during_slow_syncs",), _PACED),
    # "Race paths, reached directly"
    Mutant("stop_raises_a_failed_close", _S, (("""                try:
                    await asyncio.wrap_future(closed)
                except Exception:
                    pass  # it failed and stopped the server already, or the disk did
""", """                await asyncio.wrap_future(closed)
"""),),
           (_SP + "test_a_storage_close_that_fails_during_stop_still_stops",), _RACE),
    Mutant("stop_skips_the_disk_after_a_failed_close", _S, (("""                except Exception:
                    pass  # it failed and stopped the server already, or the disk did
            if self._disk is not None:
                self._disk.shutdown(wait=False)
""", """                except Exception:
                    self._stopped.set_result(None)
                    return
            if self._disk is not None:
                self._disk.shutdown(wait=False)
"""),),
           (_SP + "test_a_storage_close_that_fails_during_stop_still_stops",), _RACE),
    Mutant("every_read_aborted_on_a_change", _S, (("            if r.term != v.term or (r.as_leader and v.role != \"leader\"):", "            if True:"),),
           (_SP + "test_a_change_of_term_or_role_aborts_only_the_reads_it_strands",), _RACE),
    Mutant("stale_read_kept", _S, (("            if r.term != v.term or (r.as_leader and v.role != \"leader\"):", "            if r.as_leader and v.role != \"leader\":"),),
           (_SP + "test_a_change_of_term_or_role_aborts_only_the_reads_it_strands",), _RACE),
    Mutant("abort_settles_a_read_already_given_up", _S, (("                if not r.fut.done():\n                    r.fut.set_exception(ReadAborted(", "                if True:\n                    r.fut.set_exception(ReadAborted("),),
           (_SP + "test_a_change_of_term_or_role_aborts_only_the_reads_it_strands",), _RACE),
    Mutant("restore_settles_a_proposal_already_given_up", _S, (("                if not p.fut.done():\n                    p.fut.set_exception(OutcomeUnknown(", "                if True:\n                    p.fut.set_exception(OutcomeUnknown("),),
           (_SP + "test_a_snapshot_restored_past_a_proposal_whose_caller_gave_up_leaves_it",), _RACE),
    Mutant("drop_read_leaves_it_waiting", _S, (('        if not fut.done():\n            fut.cancel()\n\n    def _cancel_read', '\n    def _cancel_read'),),
           (_SP + "test_a_read_dropped_by_its_caller_is_cancelled_and_only_it",), _RACE),
    Mutant("drop_read_drops_every_read", _S, (('            if r.fut is fut:\n                del self._reads[t]\n                # The node', '            if True:\n                del self._reads[t]\n                # The node'),),
           (_SP + "test_a_read_dropped_by_its_caller_is_cancelled_and_only_it",), _RACE),
    Mutant("sync_callback_raises_on_a_closed_loop", _S, (("""            try:
                loop.call_soon_threadsafe(self._synced, f, upto)
            except RuntimeError:
                pass  # the loop has closed: the server is long stopped
""", """            loop.call_soon_threadsafe(self._synced, f, upto)
"""),),
           (_LC + "test_a_sync_done_after_the_loop_closed_is_dropped_quietly",), _RACE),
    Mutant("sync_callback_never_hands_over", _S, (("                loop.call_soon_threadsafe(self._synced, f, upto)", "                pass"),),
           (_LC + "test_a_sync_done_while_the_loop_runs_is_handed_to_it",), _RACE),
    Mutant("answer_raises_when_the_client_is_gone", _S, (("            except (OSError, ConnectionError):\n                pass  # the client went away", "            except ValueError:\n                pass  # the client went away"),),
           (_SP + "test_a_client_gone_while_its_answers_are_written_frees_their_slots",), _RACE),
    Mutant("answer_keeps_its_slot", _S, (("            finally:\n                slots.release()", "            finally:\n                pass"),),
           (_SP + "test_a_client_gone_while_its_answers_are_written_frees_their_slots",), _RACE),
    Mutant("replay_program_exits_zero", _R, (("    sys.exit(main())", "    sys.exit(0)"),),
           (_RT + "test_run_as_a_program_in_this_process_it_exits_with_main_s_status",), _RACE),
    Mutant("failed_log_close_keeps_the_lock", _ST, (("""        try:
            if log_fd >= 0:
                os.close(log_fd)
        finally:
            if lock_fd >= 0:
                os.close(lock_fd)""", """        if log_fd >= 0:
            os.close(log_fd)
        if lock_fd >= 0:
            os.close(lock_fd)"""),),
           (_STO + ".test_a_log_whose_close_fails_still_releases_the_lock_and_closes_nothing_twice",
            _SP + "test_a_storage_close_that_fails_during_stop_still_stops"), _RACE),
    Mutant("failed_log_close_closed_again", _ST, (("""        log_fd, self._log_fd = self._log_fd, -1
        lock_fd, self._lock_fd = self._lock_fd, -1
        try:
            if log_fd >= 0:
                os.close(log_fd)
        finally:
            if lock_fd >= 0:
                os.close(lock_fd)""", """        log_fd, lock_fd = self._log_fd, self._lock_fd
        self._lock_fd = -1
        try:
            if log_fd >= 0:
                os.close(log_fd)
                self._log_fd = -1
        finally:
            if lock_fd >= 0:
                os.close(lock_fd)"""),),
           (_STO + ".test_a_log_whose_close_fails_still_releases_the_lock_and_closes_nothing_twice",), _RACE),
    Mutant("restore_misses_its_last_index", _S, (('        for index in [i for i in self._proposals if i <= snap["lastIncludedIndex"]]:', '        for index in [i for i in self._proposals if i < snap["lastIncludedIndex"]]:'),),
           (_SP + "test_a_snapshot_restored_past_a_proposal_whose_caller_gave_up_leaves_it",), _RACE),
    Mutant("sync_handed_over_for_none", _S, (("                loop.call_soon_threadsafe(self._synced, f, upto)", "                loop.call_soon_threadsafe(self._synced, f, 0)"),),
           (_LC + "test_a_sync_done_while_the_loop_runs_is_handed_to_it",), _RACE),
    # "A transfer kept through compaction"
    Mutant("snapshot_transfer_never_takes_the_newest", _N,
           (('        if sent is None or (sent["snapshot"] is not current and sent["offset"] == 0):', '        if sent is None:'),),
           (_PIECES + "test_a_transfer_not_yet_under_way_takes_the_newest_snapshot",), _KEPT),
    Mutant("snapshot_transfer_resumes_from_the_start", _N,
           (('        snap, text, offset = sent["snapshot"], sent["text"], sent["offset"]', '        snap, text, offset = sent["snapshot"], sent["text"], 0'),),
           (_PIECES + "test_a_transfer_under_way_keeps_its_snapshot_when_the_leader_compacts",), _KEPT),
    Mutant("snapshot_piece_names_the_newest_term", _N,
           (('                "lastIncludedTerm": snap["lastIncludedTerm"],', '                "lastIncludedTerm": current["lastIncludedTerm"],'),),
           (_PIECES + "test_a_transfer_under_way_keeps_its_snapshot_when_the_leader_compacts",), _KEPT),
    Mutant("snapshot_transfer_switches_just_after_starting", _N,
           (('(sent["snapshot"] is not current and sent["offset"] == 0)', '(sent["snapshot"] is not current and sent["offset"] <= 10)'),),
           (_PIECES + "test_a_transfer_under_way_keeps_its_snapshot_when_the_leader_compacts",), _KEPT),
    Mutant("late_reply_moves_the_newer_transfer", _N,
           (('moved = sent is not None and sent["snapshot"]["lastIncludedIndex"] == m["lastIncludedIndex"] and m["offset"] != sent["offset"]',
             'moved = sent is not None and m["offset"] != sent["offset"]'),),
           (_PIECES + "test_a_late_reply_about_the_snapshot_a_transfer_left_behind_moves_nothing",), _KEPT),
    Mutant("piece_done_strict", _N, (('                "done": offset + size >= len(text),', '                "done": offset + size > len(text),'),),
           (_PIECES + "test_a_snapshot_whose_text_is_a_whole_number_of_pieces_is_done_on_its_last_piece",), _KEPT),
    Mutant("piece_text_from_the_cache", _N,
           (('                "data": text[offset : offset + size],', '                "data": self._snapshot_text_cache[1][offset : offset + size],'),),
           (_PIECES + "test_two_servers_on_different_snapshots_each_get_their_own_snapshot_s_text",), _KEPT),
    Mutant("installed_transfer_kept", _N, (('        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n', ""),), (_PIECES + "test_an_installed_transfer_is_not_resumed_by_a_late_reply_once_the_leader_compacts",), _KEPT),
    Mutant("installed_transfer_dropped_strictly", _N, (('        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n', '        if sent is not None and match > sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n'),), (_PIECES + "test_an_installed_transfer_is_not_resumed_by_a_late_reply_once_the_leader_compacts",), _KEPT),
    Mutant("caught_up_transfer_dropped_strictly", _N, (('            if sent is not None and new_match >= sent["snapshot"]["lastIncludedIndex"]:\n', '            if sent is not None and new_match > sent["snapshot"]["lastIncludedIndex"]:\n'),), (_PIECES + "test_a_transfer_is_dropped_once_entries_reach_exactly_its_snapshot_and_not_before",), _KEPT),
    Mutant("caught_up_transfer_dropped_early", _N, (('            if sent is not None and new_match >= sent["snapshot"]["lastIncludedIndex"]:\n', '            if sent is not None and new_match >= sent["snapshot"]["lastIncludedIndex"] - 1:\n'),), (_PIECES + "test_a_transfer_is_dropped_once_entries_reach_exactly_its_snapshot_and_not_before",), _KEPT),
    Mutant("piece_done_from_the_cache", _N, (('                "done": offset + size >= len(text),', '                "done": offset + size >= len(self._snapshot_text_cache[1]),'),), (_PIECES + "test_two_servers_on_different_snapshots_each_get_their_own_snapshot_s_text",), _KEPT),
    Mutant("piece_reset_from_the_cache", _N, (('if sent is not None and sent["offset"] >= len(sent["text"]):', 'if sent is not None and sent["offset"] >= len(self._snapshot_text_cache[1]):'),), (_PIECES + "test_two_servers_on_different_snapshots_each_get_their_own_snapshot_s_text",), _KEPT),
    Mutant("installed_transfer_dropped_early", _N, (('        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n', '        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"] - 1:\n'),), (_PIECES + "test_a_transfer_is_dropped_once_entries_reach_exactly_its_snapshot_and_not_before",), _KEPT),
    Mutant("caught_up_transfer_measured_by_the_newest", _N, (('            if sent is not None and new_match >= sent["snapshot"]["lastIncludedIndex"]:\n', '            if sent is not None and new_match >= self._snap_index:\n'),), (_PIECES + "test_a_transfer_finished_by_entries_is_dropped_even_after_the_leader_compacts_past_it",), _KEPT),
    Mutant("installed_transfer_measured_by_the_reply", _N, (('        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n', '        if sent is not None and match >= m["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n'),), (_PIECES + "test_a_late_answer_about_an_older_snapshot_from_a_server_that_held_it_already_keeps_the_newer_transfer",), _KEPT),
    Mutant("installed_transfer_dropped_after_the_send", _N, (('        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n        self._advance_commit_index()\n        nxt = self._next_index.get(frm, 1)\n        if nxt <= self._last_log_index() and (nxt > self._snap_index or moved or match > before):\n            self._send_append_entries(frm)\n', '        self._advance_commit_index()\n        nxt = self._next_index.get(frm, 1)\n        if nxt <= self._last_log_index() and (nxt > self._snap_index or moved or match > before):\n            self._send_append_entries(frm)\n        if sent is not None and match >= sent["snapshot"]["lastIncludedIndex"]:\n            del self._snapshot_sent[frm]\n'),), (_PIECES + "test_a_transfer_installed_after_the_leader_compacts_goes_straight_on_to_the_newer_snapshot",), _KEPT),
    Mutant("piece_names_the_newest_config", _N, (('                "config": snap["config"],', '                "config": current["config"],'),),
           (_PIECES + "test_a_piece_names_its_own_snapshot_s_configuration_not_the_newest_one_s",), _KEPT),
    Mutant("piece_names_the_leader_voters", _N, (('                "config": snap["config"],', '                "config": list(self._voters),'),), (_PIECES + "test_a_piece_names_its_own_snapshot_s_configuration_not_the_newest_one_s",), _KEPT),
    Mutant("piece_config_from_the_cache", _N, (('                "config": snap["config"],', '                "config": self._snapshot_text_cache[0]["config"],'),), (_PIECES + "test_a_piece_names_its_own_snapshot_s_configuration_not_the_newest_one_s",), _KEPT),
    Mutant("catch_up_timer_not_rearmed", _N, (('        c.pieces = False\n        self._host.set_timer("catchUp", self._config.election_timeout_min_ms)\n', '        c.pieces = False\n'),),
           (_PATIENT,), _NEW_SLOW),
    Mutant("catch_up_other_servers_pieces", _N,
           (('if m["offset"] > sent["offset"] and self._catch_up is not None and self._catch_up.id == frm:',
             'if m["offset"] > sent["offset"] and self._catch_up is not None:'),), (_PIECES + "test_another_server_s_snapshot_pieces_are_not_progress_for_the_server_being_caught_up",), _NEW_SLOW),
    Mutant("catch_up_answer_is_progress", _N,
           (('            self._maybe_send_timeout_now()\n            self._catch_up_progress(frm)\n            return\n',
             '            self._maybe_send_timeout_now()\n            if self._catch_up is not None and self._catch_up.id == frm:\n                self._catch_up.pieces = True\n            self._catch_up_progress(frm)\n            return\n'),),
           (_PATIENT,), _NEW_SLOW),
    # Twins of TypeScript mutants found by its review (DECISIONS.md, "The node mutants, ported").
    Mutant("timeout_now_to_a_leader", _N, (('if m["term"] != self._current_term or self._role == "leader" or not self._is_voter(self.id):',
                                             'if m["term"] != self._current_term or not self._is_voter(self.id):'),), (_NP + "MisdirectedMessageTest.test_timeout_now_from_an_old_term_or_to_a_leader_is_ignored",), _COV),
    Mutant("read_reply_from_an_older_term", _N, (('        if m["term"] != self._current_term:\n            return\n        # The answer to request n',
                                                   '        # The answer to request n'),), (_NP + "ReadIndexTest.test_a_refused_follower_read_is_dropped_and_others_wait",), _COV),
    Mutant("read_answered_twice", _N, (('if f.index is None and f.seq <= n]', 'if f.seq <= n]'),), (_NP + "ReadIndexTest.test_a_refused_follower_read_is_dropped_and_others_wait",), _COV),
    Mutant("backoff_ignores_the_followers_last", _N, (('backed = max(match + 1, min(nxt - 1, m["matchIndex"] + 1))', 'backed = max(match + 1, nxt - 1)'),), (_NP + "PipelineOffTest.test_a_refusal_backs_off_to_the_followers_last_index",), _COV),
    Mutant("backoff_from_next", _N, (('backed = max(match + 1, min(nxt - 1, m["matchIndex"] + 1))', 'backed = max(match + 1, min(nxt, m["matchIndex"] + 1))'),), (_NP + "PipelineOffTest.test_a_refusal_backs_off_to_the_followers_last_index",), _COV),
    Mutant("stale_refusal_at_match_rewinds", _N, (("            if prev <= match:\n", "            if prev < match:\n"),), (_NP + "PipelineRefusalTest.test_a_refusal_at_or_below_match_is_stale",), _COV),
    Mutant("stale_refusal_rewinds", _N, (("            if prev <= match:\n                return self._serve_reads()\n", ""),), (_NP + "PipelineRefusalTest.test_a_refusal_at_or_below_match_is_stale",), _COV),
    Mutant("pipelined_backoff_two_steps", _N, (('backed = max(match + 1, min(prev, m["matchIndex"] + 1))', 'backed = max(match + 1, min(prev - 1, m["matchIndex"] + 1))'),), (_NP + "PipelineRefusalTest.test_a_refusal_at_or_below_match_is_stale",), _COV),
    Mutant("stale_refusal_serves_no_read", _N, (('            if prev <= match:\n                return self._serve_reads()\n', '            if prev <= match:\n                return\n'),), (_NP + "ReadOnRefusalTest.test_a_stale_refusal_serves_the_read",), _COV),
    Mutant("idle_refusal_serves_no_read", _N, (('                self._send_append_entries(frm)\n            return self._serve_reads()\n        backed = max(match + 1, min(nxt - 1', '                self._send_append_entries(frm)\n            return\n        backed = max(match + 1, min(nxt - 1'),), (_NP + "ReadOnRefusalTest.test_a_refusal_that_moves_nothing_serves_the_read_with_real_followers",), _COV),
    Mutant("unpipelined_refusal_serves_no_read", _N, (('        self._next_index[frm] = max(1, backed)\n        self._send_append_entries(frm)\n        self._serve_reads()\n', '        self._next_index[frm] = max(1, backed)\n        self._send_append_entries(frm)\n'),), (_NP + "ReadOnRefusalTest.test_an_unpipelined_refusal_serves_the_read",), _COV),
    Mutant("refusal_acks_no_round", _N, (('        self._ack_round(frm, m["round"], m.get("promise"))\n        match = self._match_index.get(frm, 0)\n', '        if m["success"]:\n            self._ack_round(frm, m["round"], m.get("promise"))\n        match = self._match_index.get(frm, 0)\n'),), (_NP + "ReadOnRefusalTest.test_a_stale_refusal_serves_the_read",), _COV),
    Mutant("rewind_only_when_pipelining", _N, (('            self._rewind_stalled()\n            for p in self._replica_targets():\n                self._send_append_entries(p)\n            self._host.set_timer("heartbeat"', '            if self._config.pipeline is not False:\n                self._rewind_stalled()\n            for p in self._replica_targets():\n                self._send_append_entries(p)\n            self._host.set_timer("heartbeat"'),), (_NP + "PipelineOffTest.test_a_leader_waits_for_each_answer_and_backs_off_one_step",), _COV),
    Mutant("first_requests_held", _N, (('                and self._matched_term == m["term"]\n', ''),), (_NP + "FirstRequestsTest.test_a_new_leader_whose_followers_all_lag_repairs_them_with_no_timer",), _COV),
    Mutant("matched_under_any_leader", _N, (('and self._matched_term == m["term"]', 'and self._matched_term > 0'),), (_NP + "FirstRequestsTest.test_a_gap_is_refused_until_the_leader_has_matched",), _COV),
    Mutant("gaps_never_held", _N, (('and self._matched_term == m["term"]', 'and False'),), (_NP + "FirstRequestsTest.test_a_gap_is_refused_until_the_leader_has_matched",), _COV),
    Mutant("refusal_counts_as_a_match", _N, (('        if success:\n            self._matched_term = req["term"]\n', '        self._matched_term = req["term"]\n'),), (_NP + "FirstRequestsTest.test_a_gap_is_refused_until_the_leader_has_matched",), _COV),
    Mutant("match_not_recorded", _N, (('        if success:\n            self._matched_term = req["term"]\n', ''),), (_NP + "FirstRequestsTest.test_a_gap_is_refused_until_the_leader_has_matched",), _COV),
    Mutant("snapshot_piece_counts_as_a_match", _N, (('        if match_index > 0:\n            self._matched_term = req["term"]\n', '        self._matched_term = req["term"]\n'),), (_NP + "FirstRequestsTest.test_a_snapshot_counts_once_installed_or_already_held",), _COV),
    Mutant("snapshot_not_counted_as_a_match", _N, (('        if match_index > 0:\n            self._matched_term = req["term"]\n', ''),), (_NP + "FirstRequestsTest.test_a_snapshot_counts_once_installed_or_already_held",), _COV),
    Mutant("pipelined_backoff_below_match", _N, (('backed = max(match + 1, min(prev, m["matchIndex"] + 1))', 'backed = max(1, min(prev, m["matchIndex"] + 1))'),), (_NP + "LateShortRefusalTest.test_a_late_refusal_naming_a_short_log_resends_from_just_past_the_match",), _COV),
    Mutant("add_server_before_term_commit", _N, (('        if self._term_at(self._commit_index) != self._current_term or self._config_index > self._commit_index:\n            return False\n', '        if self._config_index > self._commit_index:\n            return False\n'),), (_NP + "RefusalTest.test_add_server_refusals",), _COV),
    Mutant("add_server_during_a_change", _N, (('        if self._term_at(self._commit_index) != self._current_term or self._config_index > self._commit_index:\n            return False\n', '        if self._term_at(self._commit_index) != self._current_term:\n            return False\n'),), (_NP + "RefusalTest.test_add_server_refusals",), _COV),
    Mutant("every_refusal_resends", _N, (('            if prev > self._backed_to.get(frm, prev):\n                return self._serve_reads()\n', ''),), (_NP + "OneResendTest.test_the_backlog_is_resent_once_and_again_only_after_a_rewind",), _COV),
    Mutant("refused_resend_ignored", _N, (('            if prev > self._backed_to.get(frm, prev):\n', '            if prev >= self._backed_to.get(frm, prev + 1):\n'),), (_NP + "OneResendTest.test_a_refusal_of_the_resend_itself_counts",), _COV),
    Mutant("resend_index_off_by_one", _N, (('self._backed_to[frm] = backed - 1', 'self._backed_to[frm] = backed'),), (_NP + "OneResendTest.test_a_refusal_of_the_resend_itself_counts",), _COV),
    Mutant("rewind_keeps_last_resend", _N, (('                self._backed_to.pop(p, None)\n', ''),), (_NP + "OneResendTest.test_the_backlog_is_resent_once_and_again_only_after_a_rewind",), _COV),
    Mutant("entries_keep_last_resend", _N, (('            if new_match > match:\n                self._backed_to.pop(frm, None)\n', ''),), (_NP + "OneResendTest.test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office",), _COV),
    Mutant("snapshot_keeps_last_resend", _N, (('        if match > before:\n            self._backed_to.pop(frm, None)\n', ''),), (_NP + "OneResendTest.test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office",), _COV),
    Mutant("new_term_keeps_last_resend", _N, (('        self._backed_to.clear()\n', ''),), (_NP + "OneResendTest.test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office",), _COV),
    Mutant("refusal_past_resend_serves_no_read", _N, (('            if prev > self._backed_to.get(frm, prev):\n                return self._serve_reads()\n', '            if prev > self._backed_to.get(frm, prev):\n                return\n'),), (_NP + "ReadOnRefusalTest.test_a_refusal_past_the_last_resend_serves_the_read",), _COV),
    Mutant("any_success_forgets_last_resend", _N, (('            if new_match > match:\n                self._backed_to.pop(frm, None)\n', '            self._backed_to.pop(frm, None)\n'),), (_NP + "OneResendTest.test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office",), _COV),
    Mutant("any_snapshot_reply_forgets_last_resend", _N, (('        if match > before:\n            self._backed_to.pop(frm, None)\n', '        self._backed_to.pop(frm, None)\n'),), (_NP + "OneResendTest.test_refusals_count_again_once_the_match_moves_and_in_a_new_term_of_office",), _COV),
    Mutant("config_unchecked", _N, (('        check_config(config, cluster)\n', ''),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_bools_pass", _N, (('        return type(v) in (int, float) and 0 < v', '        return isinstance(v, (int, float)) and 0 < v'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_zero_passes", _N, (('and 0 < v <= 2**53 - 1', 'and 0 <= v <= 2**53 - 1'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_no_upper_limit", _N, (('and 0 < v <= 2**53 - 1', 'and 0 < v'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_max_below_min", _N, (('positive(hi) and hi >= lo', 'positive(hi)'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_max_must_exceed_min", _N, (('hi >= lo', 'hi > lo'),), (_CFG + "test_a_node_takes_each_setting_up_to_its_limits_and_the_defaults",), _SET),
    Mutant("config_heartbeat_at_the_timeout", _N, (('positive(beat) and (beat < lo or', 'positive(beat) and (beat <= lo or'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_heartbeat_needs_half_the_timeout", _N, (('positive(beat) and (beat < lo or', 'positive(beat) and (beat < lo / 2 or'),), (_CFG + "test_a_node_takes_each_setting_up_to_its_limits_and_the_defaults",), _SET),
    Mutant("config_fractional_entries", _N, (('positive(most) and type(most) is int', 'positive(most)'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_threshold_nan", _N, ((' and threshold == threshold', ''),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_threshold_must_be_positive", _N, (('threshold == threshold', 'threshold > 0'),), (_CFG + "test_a_node_takes_each_setting_up_to_its_limits_and_the_defaults",), _SET),
    Mutant("config_negative_drift", _N, (('0 <= drift < 1', 'drift < 1'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_whole_drift", _N, (('0 <= drift < 1', '0 <= drift <= 1'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_drift_required", _N, (('0 <= drift < 1', '0 < drift < 1'),), (_CFG + "test_a_node_takes_each_setting_up_to_its_limits_and_the_defaults",), _SET),
    Mutant("config_fractional_chunk", _N, (('positive(chunk) and type(chunk) is int', 'positive(chunk)'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_no_voters", _N, (('len(voters) > 0 and all(v not in', 'all(v not in'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_repeated_voter", _N, (('len(voters) > 0 and all(v not in voters[:i] for i, v in enumerate(voters))', 'len(voters) > 0'),), (_CFG + "test_a_node_refuses_each_setting_that_cannot_work_naming_it_and_its_value",), _SET),
    Mutant("config_cluster_unchecked", _N, (('\n    voters = list(config.initial_voters if config.initial_voters is not None else cluster)', '\n    voters = list(config.initial_voters if config.initial_voters is not None else list(cluster)[:1])'),), (_CFG + "test_with_no_initial_voters_given_the_cluster_must_be_distinct_servers",), _SET),
    Mutant("server_config_unchecked", _S, (('        check_config(cfg, list(self.addresses))  # before anything is read from the disk or sized by it\n', ""),), (_CFG + "test_a_server_refuses_them_when_made_before_it_touches_its_directory",), _SET),
    Mutant("config_heartbeat_alone", _N, ((' or len(cluster) == 1)', ')'),), (_CFG + "test_a_server_with_no_others_may_have_any_heartbeat_interval",), _SET),
    Mutant("config_heartbeat_alone_unchecked", _N, (('need(positive(beat) and (beat < lo or', 'need((positive(beat) and beat < lo) or ('),), (_CFG + "test_a_server_with_no_others_may_have_any_heartbeat_interval",), _SET),
    Mutant("config_unknown_voter", _N, (('        if persisted is None and id in self._initial_voters and unknown:', '        if False:'),), (_CFG + "test_a_first_voter_outside_the_cluster_is_refused_only_where_this_server_may_lead_by_that_list",), _SET),
    Mutant("config_unknown_voter_restarted", _N, (('if persisted is None and id in', 'if id in'),), (_CFG + "test_a_first_voter_outside_the_cluster_is_refused_only_where_this_server_may_lead_by_that_list",), _SET),
    Mutant("config_unknown_voter_joining", _N, (('persisted is None and id in self._initial_voters and', 'persisted is None and'),), (_CFG + "test_a_first_voter_outside_the_cluster_is_refused_only_where_this_server_may_lead_by_that_list",), _SET),
    Mutant("config_voters_not_copied", _N, (('            self.initial_voters = list(self.initial_voters)\n', '            pass\n'),), (_CFG + "test_initial_voters_may_be_any_iterable_and_is_copied",), _SET),
    Mutant("no_room_for_a_command", _S, (('        if self.max_command_bytes < 1:\n', '        if False:\n'),), (_CFG + "test_a_server_whose_frames_hold_no_command_is_refused",), _SET),
    Mutant("room_for_one_byte_refused", _S, (('if self.max_command_bytes < 1:', 'if self.max_command_bytes <= 1:'),), (_CFG + "test_a_server_whose_frames_hold_no_command_is_refused",), _SET),
    Mutant("lease_ignores_promises", _N, (('min(promise, self._promise())', 'self._promise()'), ('if start is None or promise is None:', 'if start is None:'),), (_NP + "LeaseTest.test_a_lease_runs_as_long_as_a_majority_has_promised",), _PRO),
    Mutant("lease_past_the_leaders_own", _N, (('min(promise, self._promise())', 'promise'),), (_NP + "LeaseTest.test_a_lease_runs_as_long_as_a_majority_has_promised",), _PRO),
    Mutant("lease_ignores_the_leaders_clock", _N, ((' * (1 - self._drift())\n', '\n'),), (_NP + "LeaseTest.test_a_lease_runs_as_long_as_a_majority_has_promised",), _PRO),
    Mutant("longest_promise_kept", _N, (('self._promised_until[frm] = self._promise_end(echoed, promise)', 'self._promised_until[frm] = max(self._promised_until.get(frm, -INF), self._promise_end(echoed, promise))'),), (_NP + "LeaseTest.test_only_the_answer_to_the_latest_round_counts",), _PRO),
    Mutant("repeated_answer_promises_again", _N, (('if echoed <= self._acked_round.get(frm, 0):', 'if echoed < self._acked_round.get(frm, 0):'),), (_NP + "LeaseTest.test_only_the_answer_to_the_latest_round_counts",), _PRO),
    Mutant("promises_outlive_the_term", _N, (('        self._promised_until.clear()\n', ''),), (_NP + "LeaseTest.test_only_the_answer_to_the_latest_round_counts",), _PRO),
    Mutant("promise_ignores_own_clock", _N, (('return self._config.election_timeout_min_ms / (1 + self._drift())', 'return self._config.election_timeout_min_ms'),), (_NP + "LeaseTest.test_a_follower_says_how_long_it_will_vote_for_no_one_else",), _PRO),
    Mutant("append_answer_promises_nothing", _N, (('                "prevLogIndex": req["prevLogIndex"],\n                **({"promise": self._promise()} if self._config.lease_reads else {}),\n', '                "prevLogIndex": req["prevLogIndex"],\n'),), (_NP + "LeaseTest.test_a_follower_says_how_long_it_will_vote_for_no_one_else",), _PRO),
    Mutant("snapshot_answer_promises_nothing", _N, (('                "offset": offset,\n                "round": req["round"],\n                **({"promise": self._promise()} if self._config.lease_reads else {}),\n', '                "offset": offset,\n                "round": req["round"],\n'),), (_NP + "LeaseTest.test_a_follower_says_how_long_it_will_vote_for_no_one_else",), _PRO),
    Mutant("promise_without_leases", _N, (('                "prevLogIndex": req["prevLogIndex"],\n                **({"promise": self._promise()} if self._config.lease_reads else {}),\n', '                "prevLogIndex": req["prevLogIndex"],\n                "promise": self._promise(),\n'),), (_NP + "LeaseTest.test_a_follower_says_how_long_it_will_vote_for_no_one_else",), _PRO),
    Mutant("snapshot_promise_ignored", _N, (('self._ack_round(frm, m["round"], m.get("promise"))\n        # Send again only', 'self._ack_round(frm, m["round"])\n        # Send again only'),), (_NP + "LeaseTest.test_a_promise_in_answer_to_a_snapshot_piece_counts",), _PRO),
    Mutant("rounds_never_forgotten", _N, (('            del self._round_sent_at[r]\n', '            pass\n'),), (_NP + "LeaseTest.test_only_rounds_a_lease_could_rest_on_are_remembered",), _PRO),
    Mutant("rounds_forgotten_early", _N, (('if now - sent_at < self._config.election_timeout_min_ms:', 'if now - sent_at < self._config.election_timeout_min_ms / 2:'),), (_NP + "LeaseTest.test_only_rounds_a_lease_could_rest_on_are_remembered",), _PRO),
    Mutant("promise_negative", "raft_kv/wire.py", (('return type(v) in (int, float) and 0 <= v <= 2**53 - 1', 'return type(v) in (int, float) and v <= 2**53 - 1'),), (_PW,), _PRO),
    Mutant("promise_unbounded", "raft_kv/wire.py", (('and 0 <= v <= 2**53 - 1', 'and 0 <= v'),), (_PW,), _PRO),
    Mutant("same_term_vote_breaks_a_promise", _N, (('m["term"] == self._current_term and not promised', 'm["term"] == self._current_term'),), (_NP + "LeaseTest.test_a_follower_keeps_its_promise_when_its_term_rises_before_the_vote_request_comes",), _PRO),
    Mutant("promise_kept_from_a_transfer", _N, (('        promised = self._config.lease_reads and self._leader_contact and m.get("transfer") is not True\n', '        promised = self._config.lease_reads and self._leader_contact\n'),), (_NP + "LeaseTest.test_a_follower_keeps_its_promise_when_its_term_rises_before_the_vote_request_comes",), _PRO),
    Mutant("promise_kept_without_leases", _N, (('        promised = self._config.lease_reads and self._leader_contact and m.get("transfer") is not True\n', '        promised = self._leader_contact and m.get("transfer") is not True\n'),), (_NP + "LeaseTest.test_a_follower_keeps_its_promise_when_its_term_rises_before_the_vote_request_comes",), _PRO),
    Mutant("removed_leader_counts_its_promise", _N, (('        if self._is_voter(self.id):\n            ends.append(', '        if True:\n            ends.append('),), (_NP + "LeaseTest.test_a_leader_that_is_no_longer_a_voter_does_not_count_its_own_promise",), _PRO),
    Mutant("promise_not_waited_out", "raft_kv/server.py", (('            await self._wait_out(before / 1000)\n', ''),), (_LP + "test_no_stale_read_after_followers_restart_with_leases_off",), _KEP),
    Mutant("promise_not_waited_out_shorter", "raft_kv/server.py", (('            await self._wait_out(before / 1000)\n', ''),), (_LP + "test_no_stale_read_after_followers_restart_with_a_shorter_timeout",), _KEP),
    Mutant("promise_waited_for_the_new_timeout", "raft_kv/server.py", (('            await self._wait_out(before / 1000)\n', '            await self._wait_out(now / 1000)\n'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("promise_waited_at_every_start", "raft_kv/server.py", (('        if now < before:\n', '        if now <= before:\n'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("promise_of_leases_off", "raft_kv/server.py", (('self.config.election_timeout_min_ms if self.config.lease_reads else 0', 'self.config.election_timeout_min_ms'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("promise_forgotten_before_the_wait", "raft_kv/server.py", (('        if now < before:\n', '        self.storage.promise(now)\n        if now < before:\n'),), (_LP + "test_while_it_waits_it_takes_no_part_and_an_interrupted_wait_starts_again",), _KEP),
    Mutant("promise_never_lowered", "raft_kv/server.py", (('        if now != before:\n', '        if now > before:\n'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("promise_never_raised", "raft_kv/server.py", (('        if now != before:\n', '        if now < before:\n'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("started_after_a_stop", "raft_kv/server.py", (('            if self._stopped is not None:\n                raise ServerStopped', '            if False:\n                raise ServerStopped'),), (_LP + "test_stopped_while_it_waits_it_never_starts",), _KEP),
    Mutant("started_twice_at_once", "raft_kv/server.py", (('self._running or self._starting or', 'self._running or'),), (_LP + "test_while_it_waits_it_takes_no_part_and_an_interrupted_wait_starts_again",), _KEP),
    Mutant("started_after_stopping", "raft_kv/server.py", ((' or self._stopped is not None or self.failure', ' or self.failure'),), (_LP + "test_stopped_while_it_waits_it_never_starts",), _KEP),
    Mutant("failed_wait_keeps_the_directory", "raft_kv/server.py", (('            await self._keep_promise()\n        except BaseException:\n            self.storage.close()\n', '            await self._keep_promise()\n        except BaseException:\n'),), (_LP + "test_a_server_that_cannot_record_its_promise_does_not_start",), _KEP),
    Mutant("damaged_promise_reads_as_none", "raft_kv/storage.py", (('if not isinstance(doc, dict) or type(doc.get("promised")) not in (int, float):\n', 'if not isinstance(doc, dict) or type(doc.get("promised")) not in (int, float):\n            return 0\n'),), (_STO + ".test_a_damaged_promise_refuses_to_open",), _KEP),
    Mutant("promise_not_read_back", "raft_kv/storage.py", (('        self.promised = self._read_promise()\n', ''),), (_STO + ".test_what_was_promised_is_read_back_and_outlives_checkpoints",), _KEP),
    Mutant("promise_replaced_unsynced", "raft_kv/storage.py", (('            _write_all(fd, frame)\n            _full_sync(fd, self.sync_mode)\n', '            _write_all(fd, frame)\n'),), (_STO + ".test_a_promise_is_durable_before_it_counts_and_a_crash_leaves_the_last_one",), _KEP),
    Mutant("promise_name_not_synced", "raft_kv/storage.py", (('        os.replace(tmp, final)\n        _sync_dir(self.path, self.sync_mode)\n', '        os.replace(tmp, final)\n'),), (_STO + ".test_a_promise_is_durable_before_it_counts_and_a_crash_leaves_the_last_one",), _KEP),
    Mutant("start_not_tried_again", "raft_kv/server.py", (('        finally:\n            self._starting = False\n', '        finally:\n            pass\n'),), (_LP + "test_a_start_that_failed_can_be_tried_again_and_lets_the_directory_go",), _KEP),
    Mutant("stop_leaves_the_wait", "raft_kv/server.py", (('            self._waiting_out.set()\n', '            pass\n'),), (_LP + "test_stopped_while_it_waits_it_never_starts",), _KEP),
    Mutant("drift_shortens_the_wait", "raft_kv/server.py", (('self._wait_out(before / 1000)', 'self._wait_out(before / 1000 / (1 + self.config.max_clock_drift))'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("promise_rewritten_every_start", "raft_kv/server.py", (('        if now != before:\n', '        if now != before or now > 0:\n'),), (_LP + "test_only_a_start_that_would_break_the_last_promise_waits",), _KEP),
    Mutant("stale_disk_thread_after_reopening", "raft_kv/storage.py", (('        self._submit = None  # a thread an earlier open was given (run_on) may be gone\n', ''),), (_LP + "test_a_start_that_failed_can_be_tried_again_and_lets_the_directory_go",), _KEP),
    # "Retry pauses, counted"
    Mutant("pause_on_first_redirect", "raft_kv/client.py", (('                if redirects > 1:  # servers naming each other: their views are stale, so wait a little\n', '                if redirects > 0:  # servers naming each other: their views are stale, so wait a little\n'),), (_PT,), _PAUSE),
    Mutant("no_pause_on_second_redirect", "raft_kv/client.py", (('                    await asyncio.sleep(self.retry_pause)\n                continue\n', '                    pass\n                continue\n'),), (_PT,), _PAUSE),
    Mutant("no_pause_after_connection_error", "raft_kv/client.py", (('                self._next_target(target)\n                await asyncio.sleep(self.retry_pause)\n                continue\n', '                self._next_target(target)\n                continue\n'),), (_PT,), _PAUSE),
    Mutant("no_pause_after_a_retried_answer", "raft_kv/client.py", (('                self._next_target(target)\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target', '                self._next_target(target)\n\n    def _next_target'),), (_PT,), _PAUSE),
    Mutant("retried_answer_pause_zero", "raft_kv/client.py", (('                self._next_target(target)\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target', '                self._next_target(target)\n            await asyncio.sleep(0)\n\n    def _next_target'),), (_PT,), _PAUSE),
    Mutant('redirects_counted_over_the_clients_life', "raft_kv/client.py", (('                if redirects > 1:  # servers naming each other: their views are stale, so wait a little\n', '                if self.redirects > 1:  # servers naming each other: their views are stale, so wait a little\n'),), (_PT2,), _PAUSE),
    Mutant('move_on_resets_the_redirect_count', "raft_kv/client.py", (('                self._next_target(target)\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target', '                self._next_target(target)\n            redirects = 0\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target'),), (_PT2,), _PAUSE),
    Mutant('move_on_notleader_counted_as_a_redirect', "raft_kv/client.py", (('                self._next_target(target)\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target', '                self._next_target(target)\n                if kind == "NotLeader":\n                    redirects += 1\n            await asyncio.sleep(self.retry_pause)\n\n    def _next_target'),), (_PT2,), _PAUSE),
    Mutant('no_pause_after_an_attempt_times_out', "raft_kv/client.py", (('            except (OSError, ConnectionError, TimeoutError):\n', '            except TimeoutError:\n                self._next_target(target)\n                continue\n            except (OSError, ConnectionError):\n'),), (_PT2,), _PAUSE),
    Mutant('no_pause_after_a_hang_up', "raft_kv/client.py", (('            except (OSError, ConnectionError, TimeoutError):\n', '            except ConnectionError as e:\n                if "closed" in str(e):\n                    self._next_target(target)\n                    continue\n                self._next_target(target)\n                await asyncio.sleep(self.retry_pause)\n                continue\n            except (OSError, TimeoutError):\n'),), (_PT2,), _PAUSE),
    Mutant('redirect_pause_doubled', "raft_kv/client.py", (('                    await asyncio.sleep(self.retry_pause)\n                continue\n', '                    await asyncio.sleep(self.retry_pause * 2)\n                continue\n'),), (_PT,), _PAUSE),
    Mutant('connection_error_pause_doubled', "raft_kv/client.py", (('                self._next_target(target)\n                await asyncio.sleep(self.retry_pause)\n                continue\n', '                self._next_target(target)\n                await asyncio.sleep(self.retry_pause * 2)\n                continue\n'),), (_PT,), _PAUSE),
    # "Follower reads asked again"
    Mutant('never_asked_again', _N, (('        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n        self._ask_again()\n', '        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n'),), ('tests.test_node_paths.AskAgainTest.test_it_asks_again_from_the_threshold_on_under_a_new_id', 'tests.test_node_paths.AskAgainTest.test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting'), _ASK),
    Mutant('asked_again_only_on_appendentries', _N, (('        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n        self._ask_again()\n\n    def _handle_append_entries(self, m: Message) -> None:\n', '        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n\n    def _handle_append_entries(self, m: Message) -> None:\n        self._ask_again()\n'),), ('tests.test_node_paths.AskAgainTest.test_a_snapshot_from_the_leader_is_a_time_to_ask_again_too',), _ASK),
    Mutant('asked_again_before_the_contact_timer', _N, (('        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n        self._ask_again()\n', '        self._ask_again()\n        self._host.set_timer("contact", self._config.election_timeout_min_ms)\n'),), ('tests.test_node_paths.AskAgainTest.test_asking_again_comes_after_the_contact_timer_is_set',), _ASK),
    Mutant('asked_again_a_tick_early', _N, (('        if not any(f.index is None and now - f.sent_at >= min_ms for f in self._follower_reads):\n', '        if not any(f.index is None and now - f.sent_at >= min_ms - 1 for f in self._follower_reads):\n'),), ('tests.test_node_paths.AskAgainTest.test_it_asks_again_from_the_threshold_on_under_a_new_id',), _ASK),
    Mutant('asked_again_at_the_heartbeat', _N, (('        min_ms = self._config.election_timeout_min_ms\n', '        min_ms = self._config.heartbeat_interval_ms\n'),), ('tests.test_node_paths.AskAgainTest.test_it_asks_again_from_the_threshold_on_under_a_new_id',), _ASK),
    Mutant('asked_again_without_a_rate_limit', _N, (('        if now - self._asked_again_at < min_ms:\n            return\n', ''),), ('tests.test_node_paths.AskAgainTest.test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting',), _ASK),
    Mutant('rate_limit_never_started', _N, (('        self._asked_again_at = now\n', ''),), ('tests.test_node_paths.AskAgainTest.test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting',), _ASK),
    Mutant('answered_read_asked_again', _N, (('        if not any(f.index is None and now - f.sent_at >= min_ms for f in self._follower_reads):\n', '        if not any(now - f.sent_at >= min_ms for f in self._follower_reads):\n'),), ('tests.test_node_paths.AskAgainTest.test_a_read_with_its_index_is_not_asked_for_again_though_another_read_waits',), _ASK),
    Mutant('clock_read_with_nothing_waiting', _N, (('        if not any(f.index is None for f in self._follower_reads):\n            return\n        now = self._host.now()\n', '        now = self._host.now()\n'),), ('tests.test_node_paths.AskAgainTest.test_with_no_read_waiting_it_does_not_read_its_clock_for_one',), _ASK),
    Mutant('clock_read_with_a_read_waiting_to_apply', _N, (('        if not any(f.index is None for f in self._follower_reads):\n            return\n        now = self._host.now()\n', '        if not self._follower_reads:\n            return\n        now = self._host.now()\n'),), ('tests.test_node_paths.AskAgainTest.test_with_no_read_waiting_it_does_not_read_its_clock_for_one',), _ASK),
    Mutant('clock_read_for_each_read', _N, (('        if not any(f.index is None and now - f.sent_at >= min_ms for f in self._follower_reads):\n', '        if not any(f.index is None and self._host.now() - f.sent_at >= min_ms for f in self._follower_reads):\n'),), ('tests.test_node_paths.AskAgainTest.test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting',), _ASK),
    Mutant('read_stamped_at_zero', _N, (('        self._follower_reads.append(_FollowerRead(rid, self._read_seq, token, None, self._host.now()))\n', '        self._follower_reads.append(_FollowerRead(rid, self._read_seq, token, None, 0))\n'),), ('tests.test_node_paths.AskAgainTest.test_it_asks_again_from_the_threshold_on_under_a_new_id',), _ASK),
    Mutant('read_numbered_zero', _N, (('        self._follower_reads.append(_FollowerRead(rid, self._read_seq, token, None, self._host.now()))\n', '        self._follower_reads.append(_FollowerRead(rid, 0, token, None, self._host.now()))\n'),), ('tests.test_node_paths.AskAgainTest.test_an_answer_serves_no_read_asked_for_after_its_request_nor_one_from_another_incarnation',), _ASK),
    Mutant('answer_serves_only_its_own_read', _N, (('        rs = [f for f in self._follower_reads if f.index is None and f.seq <= n]\n', '        rs = [f for f in self._follower_reads if f.index is None and f.seq == n]\n'),), ('tests.test_node_paths.AskAgainTest.test_a_lost_read_is_served_by_an_answer_that_comes_after_the_next_request_asked_again',), _ASK),
    Mutant('answer_serves_later_reads', _N, (('        rs = [f for f in self._follower_reads if f.index is None and f.seq <= n]\n', '        rs = [f for f in self._follower_reads if f.index is None]\n'),), ('tests.test_node_paths.AskAgainTest.test_an_answer_serves_no_read_asked_for_after_its_request_nor_one_from_another_incarnation',), _ASK),
    Mutant('answer_from_another_incarnation_taken', _N, (('        if not dot or nonce != self._read_nonce or not num.isdigit():\n', '        if not dot or not num.isdigit():\n'),), ('tests.test_node_paths.AskAgainTest.test_an_answer_serves_no_read_asked_for_after_its_request_nor_one_from_another_incarnation',), _ASK),
    Mutant('one_answer_serves_one_read', _N, (('        for r in rs:\n            r.index = m["index"]\n', '        rs[0].index = m["index"]\n'),), ('tests.test_node_paths.AskAgainTest.test_one_request_asks_again_for_all_reads_overdue_and_its_answer_serves_every_read_waiting',), _ASK),
    Mutant('refusal_drops_one_read', _N, (('            self._follower_reads = [f for f in self._follower_reads if f not in rs]\n', '            self._follower_reads = [f for f in self._follower_reads if f is not rs[0]]\n'),), ('tests.test_node_paths.AskAgainTest.test_a_refusal_drops_every_read_asked_for_up_to_its_request_and_none_after',), _ASK),
    Mutant('cancel_keeps_follower_reads', _N, (('        self._follower_reads = [f for f in self._follower_reads if f.token != token]\n        self._reads = [r for r', '        self._reads = [r for r'),), ('tests.test_node_paths.AskAgainTest.test_a_read_cancelled_is_not_asked_for_again_nor_served',), _ASK),
    Mutant('cancel_keeps_leader_reads', _N, (('        self._reads = [r for r in self._reads if r.remote is not None or r.token != token]\n', ''),), ('tests.test_node_paths.AskAgainTest.test_a_leader_forgets_its_own_cancelled_read_and_keeps_its_followers',), _ASK),
    Mutant('cancel_drops_follower_requests', _N, (('        self._reads = [r for r in self._reads if r.remote is not None or r.token != token]\n', '        self._reads = [r for r in self._reads if r.token != token]\n'),), ('tests.test_node_paths.AskAgainTest.test_a_leader_forgets_its_own_cancelled_read_and_keeps_its_followers',), _ASK),
    Mutant('server_keeps_a_read_its_caller_gave_up_on', _S, (('                self._enqueue(functools.partial(self._cancel_read, t))\n', ''),), ('tests.test_server.AskAgainServerTest.test_a_follower_read_its_caller_gave_up_on_is_forgotten_by_the_node',), _ASK),
    # "Refused reads told"
    Mutant('leader_answers_outsiders', _N, ((' or self._role != "leader" or frm not in self._replica_targets():', ' or self._role != "leader":'),), ('tests.test_node_paths.RefusedReadTest.test_a_leader_refuses_a_read_from_a_server_it_does_not_replicate_to_and_answers_one_it_is_catching_up', 'tests.test_server.RefusedReadServerTest.test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader'), _REF),
    Mutant('leader_refuses_a_server_catching_up', _N, ((' or frm not in self._replica_targets():', ' or frm not in self._peers():'),), ('tests.test_node_paths.RefusedReadTest.test_a_leader_refuses_a_read_from_a_server_it_does_not_replicate_to_and_answers_one_it_is_catching_up',), _REF),
    Mutant('refusal_not_told', _N, (('            self._follower_reads = [f for f in self._follower_reads if f not in rs]\n            for r in rs:\n                self._host.read_refused(r.token)\n', '            self._follower_reads = [f for f in self._follower_reads if f not in rs]\n'),), ('tests.test_node_paths.RefusedReadTest.test_a_follower_tells_its_host_of_each_read_the_leader_refused_once_and_of_no_other', 'tests.test_server.RefusedReadServerTest.test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader'), _REF),
    Mutant('refusal_told_before_the_read_is_dropped', _N, (('            self._follower_reads = [f for f in self._follower_reads if f not in rs]\n            for r in rs:\n                self._host.read_refused(r.token)\n', '            for r in rs:\n                self._host.read_refused(r.token)\n            self._follower_reads = [f for f in self._follower_reads if f not in rs]\n'),), ('tests.test_node_paths.RefusedReadTest.test_a_follower_tells_its_host_of_each_read_the_leader_refused_once_and_of_no_other',), _REF),
    Mutant('server_ignores_a_refusal', _S, (('        r = self._reads.pop(token, None)\n        if r is not None and not r.fut.done():\n            r.fut.set_exception(self._not_leader())', '        pass'),), ('tests.test_server.RefusedReadServerTest.test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader', 'tests.test_server.RefusedReadServerTest.test_a_refusal_for_a_read_its_caller_gave_up_on_or_never_made_is_skipped'), _REF),
    Mutant('server_refusal_aborts_instead', _S, (('            r.fut.set_exception(self._not_leader())\n\n    # --- Syncs', '            r.fut.set_exception(ReadAborted("refused"))\n\n    # --- Syncs'),), ('tests.test_server.RefusedReadServerTest.test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader', 'tests.test_server.RefusedReadServerTest.test_a_refusal_for_a_read_its_caller_gave_up_on_or_never_made_is_skipped'), _REF),
    Mutant('server_refusal_fails_a_done_future', _S, (('        if r is not None and not r.fut.done():\n            r.fut.set_exception(self._not_leader())', '        if r is not None:\n            r.fut.set_exception(self._not_leader())'),), ('tests.test_server.RefusedReadServerTest.test_a_refusal_for_a_read_its_caller_gave_up_on_or_never_made_is_skipped',), _REF),
    Mutant('server_refusal_keeps_the_read', _S, (('        r = self._reads.pop(token, None)\n        if r is not None and not r.fut.done():\n            r.fut.set_exception(self._not_leader())', '        r = self._reads.get(token)\n        if r is not None and not r.fut.done():\n            r.fut.set_exception(self._not_leader())'),), ('tests.test_server.RefusedReadServerTest.test_a_read_on_a_server_removed_from_the_configuration_fails_at_once_naming_the_leader', 'tests.test_server.RefusedReadServerTest.test_a_refusal_for_a_read_its_caller_gave_up_on_or_never_made_is_skipped'), _REF),
    Mutant('leader_never_lost', _N, (('                self._lose_leader()\n', ''),), ('tests.test_node_paths.RefusedReadTest.test_a_follower_that_hears_nothing_from_its_leader_for_an_election_timeout_gives_up_its_reads', 'tests.test_node_paths.RefusedReadTest.test_a_server_outside_its_own_configuration_forgets_its_leader_too_though_it_starts_no_election'), _REF),
    Mutant('lost_leader_kept', _N, (('        "Refused reads told")."""\n        self._leader_id = None\n', '        "Refused reads told")."""\n'),), ('tests.test_node_paths.RefusedReadTest.test_a_server_outside_its_own_configuration_forgets_its_leader_too_though_it_starts_no_election',), _REF),
    Mutant('lost_reads_kept', _N, (('        if not gone:\n            return\n        self._follower_reads = []\n', '        if not gone:\n            return\n'),), ('tests.test_node_paths.RefusedReadTest.test_a_server_outside_its_own_configuration_forgets_its_leader_too_though_it_starts_no_election',), _REF),
    Mutant('lost_reads_not_told', _N, (('        for f in gone:\n            self._host.read_refused(f.token)\n', ''),), ('tests.test_node_paths.RefusedReadTest.test_a_follower_that_hears_nothing_from_its_leader_for_an_election_timeout_gives_up_its_reads', 'tests.test_server.RefusedReadServerTest.test_a_removed_server_whose_read_request_is_lost_gives_it_up_after_an_election_timeout'), _REF),
    Mutant('refusal_told_for_the_first_read_only', _N, (('            for r in rs:\n                self._host.read_refused(r.token)\n', '            self._host.read_refused(rs[0].token)\n'),), ('tests.test_node_paths.RefusedReadTest.test_one_refusal_covering_several_reads_tells_the_host_of_each',), _REF),
    Mutant('leader_kept_with_no_read_waiting', _N, (('        self._leader_id = None\n        gone = self._follower_reads\n        if not gone:\n            return\n', '        gone = self._follower_reads\n        if not gone:\n            return\n        self._leader_id = None\n'),), ('tests.test_node_paths.RefusedReadTest.test_a_server_outside_its_own_configuration_forgets_its_leader_too_though_it_starts_no_election',), _REF),
    Mutant('reads_given_up_after_the_pre_vote', _N, (('                self._lose_leader()\n                if not self._is_voter(self.id):\n                    self._reset_election_timer()\n                elif self._config.pre_vote is not False:\n                    self._start_pre_vote()\n                else:\n                    self._start_election()\n', '                if not self._is_voter(self.id):\n                    self._reset_election_timer()\n                elif self._config.pre_vote is not False:\n                    self._start_pre_vote()\n                else:\n                    self._start_election()\n                self._lose_leader()\n'),), ('tests.test_node_paths.RefusedReadTest.test_with_pre_vote_on_the_host_hears_of_reads_given_up_before_the_pre_vote_goes_out',), _REF),
    Mutant('record_unchecked', _ST, (('    _check_record(r)\n    if state is None:\n', '    if state is None:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing', _STO + '.test_a_stored_record_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('record_checked_after_the_term_and_vote', _ST, (('    _check_record(r)\n    if state is None:\n', '    if state is None:\n'), ('    if snap is not None:\n        del log[:drop]\n', '    _check_record(r)\n    if snap is not None:\n        del log[:drop]\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('bool_taken_as_int', _ST, (('    return type(v) is int  # not bool', '    return isinstance(v, int)  # not bool'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('term_vote_unchecked', _ST, (('    if tv is not None:\n        _check_term_vote(tv, "termVote")\n', ''),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('voted_for_presence_unchecked', _ST, (('_is_int(tv.get("currentTerm")) and "votedFor" in tv\n', '_is_int(tv.get("currentTerm"))\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('snapshot_unchecked', _ST, (('    if snap is not None:\n        _check_snapshot(snap)\n', ''),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('log_shape_unchecked', _ST, (('        if type(rl) is not dict:\n', '        if False:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('log_from_unchecked', _ST, (('        if not _is_int(rl.get("from")):\n', '        if False:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('entries_type_unchecked', _ST, (('    if type(entries) is not list:\n', '    if False:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing', _STO + '.test_a_stored_record_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('entries_items_unchecked', _ST, (('    for e in entries:\n', '    for e in []:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing', _STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('last_entry_only_checked', _ST, (('    for e in entries:\n', '    for e in entries[-1:]:\n'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing',), _CHK),
    Mutant('entry_term_unchecked', _ST, (('        if not (type(e) is dict and _is_int(e.get("term"))):', '        if not type(e) is dict:'),), (_STO + '.test_a_record_not_of_the_nodes_shape_raises_and_changes_nothing', _STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('checkpoint_state_unchecked', _ST, (('        if state is not None:\n            _check_state(state)\n', ''),), (_STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('checkpoint_null_refused', _ST, (('        if state is not None:\n            _check_state(state)\n', '        _check_state(state)\n'),), (_STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('checkpoint_log_unchecked', _ST, (('    _check_entries(state.get("log"), "checkpoint log")\n', ''),), (_STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
    Mutant('checkpoint_snapshot_unchecked', _ST, (('    if state.get("snapshot") is not None:\n        _check_snapshot(state["snapshot"])\n', ''),), (_STO + '.test_a_checkpoint_state_not_of_the_nodes_shape_is_refused_on_opening',), _CHK),
)
