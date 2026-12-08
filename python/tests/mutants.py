"""Planted bugs the tests are said to catch, for tests/mutate.py.

Each is a change to the code (`edits`: exact text, each found once, and what replaces it) and the
tests that fail with it. They are some of the mutants DECISIONS.md's sections name (which, is in
its "Mutants kept as a list"), not all; a mutant that
the tests stop catching is a test that stopped testing what it was written for. Add the mutants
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
_SYNC = "tests.test_server.BackgroundSyncTest"
_TR = "tests.test_transport.TransportTest"

_SNAP_COPY = '{**msg, "matchIndex": match, "lastIncludedIndex": 0, "offset": 0}'
_THROTTLE = "and (snapshot or loop.time() - s._reply_out"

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
)
