# Threat model

Who may try what against a `raft_kv` cluster, what stops them, and what nothing stops. It is of a server set up as `OPERATIONS.md` says: with TLS, and a port for clients of its own. **Without TLS nothing here is defended
but the server's memory and files** ("Without TLS", below). Each defence names a test that tries it; `tests/test_threats.py` checks that they are there. Nobody outside the project has reviewed any of this yet, and it is an alpha.

## What there is to protect

- **The data:** that nobody reads it who may not, and that nobody changes it but by a command that they may give.
- **Raft's promise:** what was confirmed stays, and all servers agree.
- **The service:** that a majority goes on answering.
- **The keys:** the CA's makes any server and any client; a server's is that server; a client's is that client.

## Who is trusted with what

| Who | Trusted with |
|---|---|
| Whoever has the CA's key | everything |
| A server, and whoever has its key, its disk or its administrator's rights | everything: all data, and Raft's promise. **One is enough** |
| A client named in `admins` | who the servers are, who leads, and when a snapshot is taken: so it can stop the service, leave the data on one disk, and have the servers dial any address. It reads no more data than another client |
| Any other client with a certificate | what `authorize` lets it, which is **all commands and queries unless you give one**; and without asking it: its share of the sessions, whether a session of a given number exists, which server leads and where, and the text of what your `apply()` and `query()` raise |
| Whoever reaches the metrics' port | the numbers there: sizes, terms, the cluster's name and the servers' numbers. No data, and no client's name |
| Whoever reaches the other ports without a certificate | nothing but the certificate of the server that they reached, with its number |

## Defended against

**Somebody on the network,** who reads, changes, repeats or makes up what passes:

| They try | What stops it | Test |
|---|---|---|
| To read data on its way | TLS 1.3 between all | `test_threats.NetworkTest.test_what_passes_cannot_be_read_repeated_or_changed` |
| To change it, or send it again | the same: the connection ends, and the client's session has its command applied once | `test_threats.NetworkTest.test_what_passes_cannot_be_read_repeated_or_changed` |
| To have an older TLS used | none is taken | `test_threats.NetworkTest.test_no_older_tls_is_taken` |
| To be a client with no certificate, one of another CA or one that expired | refused before anything it asks is read | `test_tls.ServersTest.test_nobody_is_taken_without_a_certificate_of_the_ca`, `test_threats.NetworkTest.test_an_expired_certificate_opens_nothing` |
| To be a server | its certificate must name it | `test_tls.ServersTest.test_a_server_is_the_one_its_certificate_names_and_no_other` |
| To stand in for a server, to a client or another server | both ends show a certificate, and nothing is asked before | `test_tls.ServersTest.test_a_client_asks_only_a_server_and_a_server_only_the_one_it_dials` |
| To hold connections that never finish | they are counted and closed | `test_tls.ServersTest.test_connections_that_never_finish_the_handshake_are_counted_and_closed` |

**A client with a certificate,** and bad intentions or a bad bug:

| It tries | What stops it | Test |
|---|---|---|
| To speak as a server | a client's certificate makes no server | `test_tls.ServersTest.test_a_server_is_the_one_its_certificate_names_and_no_other` |
| To do what it may not | `authorize`, if you give one; only `True` allows | `test_quota.QuotaTest.test_what_authorize_allows` |
| To add or remove servers | `admins`: nobody, unless named | `test_admin.RightsTest.test_only_the_admins_named_and_whatever_authorize_says` |
| To use another's session, for its answers or in its name | a session is its opener's | `test_quota.QuotaTest.test_a_session_taken_from_another_client_is_refused` |
| To take all sessions or connections | a share for each name, half unless you say | `test_quota.QuotaTest.test_one_client_s_sessions_leave_room_for_another_s`, `test_quota.QuotaTest.test_one_client_s_connections_push_out_its_own` |
| To crash a server with what it sends | all of it is checked first, and fuzzed | `test_fuzz.FuzzTest.test_a_short_run_finds_nothing` |
| To stop all servers for good with a command that leaves the state such that it cannot be written | a server goes on without a snapshot, and says so | `test_threats.StateTest.test_a_state_that_cannot_be_written_stops_nobody` |
| The same with one that your `apply()` refuses, by an exception that cannot be shown | it is told as one whose text cannot be made | `test_threats.StateTest.test_a_refusal_that_cannot_be_shown_stops_nobody` |
| To go on once it is revoked | its connections end, and no new one is made | `test_tls.ServersTest.test_a_revoked_client_is_closed_with_what_it_asked_and_not_taken_again` |

**Another user of a server's machine,** without its administrator's rights:

| They try | What stops it | Test |
|---|---|---|
| To read the data, or to keep the server from starting by holding its lock | the files that it makes are its owner's alone, and so is a directory. One from a commit before 2026-12-25 needs `chmod -R go= DIR` once | `test_threats.FilesTest.test_a_directory_is_for_its_owner_alone` |

## Slowed, not stopped

- **A flood of new connections** needs no certificate. Open connections go on, with about half the writes when it was measured, but a new one may take several tries. Nothing is limited by address. **Let only the servers reach the servers' port.**
- **A client that asks as fast as it can** slows the others a great deal, unless `client_quota` has a `rate`; and one whose requests wait can hold every turn, unless it has `requests`. Neither is limited by default.
- **A slow `query()` or `apply()`** of your own holds the server for as long as it takes. If a client can choose a slow one, it can hold the leader: `authorize` can refuse it.
- **Whoever has several names** has as many shares. Whoever gives out certificates decides that.
- **Whoever reaches the metrics' port** needs no certificate, and nothing limits how often they ask: one program with 64 connections took a server from 1,816 writes a second to 256. They can also keep its 16 places busy, so that your monitoring gets no answer, which looks like a server that is down.
  **Let only your monitoring reach it.**
- **A client that fills the state,** or the disk, with what it may write: nothing limits that but your `apply()` or `authorize`. A full disk stops a server, which warns before.
- **A state that cannot be written** stops nobody, but the log grows until it is put right, and no backup can be made. `apply()` is where to refuse what leads to it: before anything changes.

## Not defended against

- **One bad server.** Raft trusts its members, and this is Raft: a server that lies, or somebody with its key, can read everything, undo what was confirmed, and stop the others. **A server that was removed still can,** as its certificate is as good as before: with it, one message
  put an entry in the log of a cluster it had left, had it applied, and took the term up by 50. Revoke it on every server (`test_threats.RemovedServerTest.test_its_certificate_is_good_until_revoked`).
- **Whoever can write a server's disk.** The checksums there find accidents. Whoever changes a file can make its checksum too. That a server notices an older copy of its directory is also for accidents.
- **A backup that somebody changed.** `restore` finds accidents, not a forger: keep backups where only you can write.
- **Whoever can read a server's disk, its swap or core dumps, or a backup.** None is encrypted here: use an encrypted disk, and encrypt what you copy away. A key that needs a password is refused, as nobody is there to type it.
- **A CA's key that is lost to somebody.** Everything has to be made anew, with another CA (`README.md`, "TLS").
- **One CA for two clusters.** A server of one could stand in for the same number of the other. The cluster's name catches the mistake, not the attack.
- **What can be told from outside:** who talks to whom, when, and how much, though not what.
- **Clocks.** Sessions age by the leader's, and certificates expire by each machine's. Whoever sets them can bring back an expired certificate, or have sessions that are in use make room for new ones once the table is full. A client whose session went is told that it does not know if its
  last command was done; a program that then sends it anew may do it twice. With `lease_reads`, a clock that runs at another speed than
  `max_clock_drift` allows gives old answers.
- **What clients put in.** It is data to this library. What your `apply()`, `query()`, `authorize` or other programs make of it is theirs to check. The first 60 characters of a request that makes no sense can be in the log, and all that an exception of your `authorize` says, and 300 characters of one of your `snapshot()`. `JsonLines` keeps each entry on a line; another format may not.
- **A connection that is open when its certificate expires** goes on. Only revoking ends it.
- **The metrics, on their way:** they are not encrypted, and anybody on that network can read them, or say that all is well.
- **Files' rights that you set:** the server does not check who else can read its key.
- **Revoking is by hand,** on each server. There are no revocation lists from the CA and no OCSP. A server where it was forgotten lets them in.
- **Where the code comes from.** Nothing is published: `raft-kv` on PyPI, if there is one, is not this. The server needs nothing but Python's standard library and its OpenSSL, whose faults are yours to keep up with.

## Without TLS

There are no names, so whoever reaches a port is whoever they say:

- **on the clients' port,** any client: they can read, write, use others' sessions, and fill the table of sessions. They cannot be a server there (`test_client_port.ClientPortTest.test_nobody_on_the_client_port_can_claim_to_be_a_peer`), nor add or remove one, unless `admins="anyone"`
  (`test_admin.RightsTest.test_nobody_unless_the_server_says_so`);
- **on the servers' port, or a port that both share,** any server, and so the end of Raft's promise;
- **on the way,** all of it can be read and changed.

What stays is what keeps a server up: the limits on connections and memory, and the checks of what is sent. Only for a network where everybody is trusted.

## What this asks of you

1. The CA's key on none of the servers, and one CA for each cluster.
2. The servers' port open to the servers alone, and the metrics' port to your monitoring alone.
3. `authorize`, unless every client may do everything, and a `rate`, unless every client is reasonable.
4. A certificate of its own for each program, and few names in `admins`.
5. Revoke on every server whoever is gone: a client, and a server that was removed or whose machine was lost.
6. Encrypted disks and backups, if the data is private.
7. New certificates before the old expire (the servers warn of their own, and of those that clients connect with), and Python and OpenSSL kept up to date.

There is no private address for reports of security problems yet.
