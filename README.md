# Hot Backend Stuffing

This is an modification of HotStuff to include an additional backend server that is also distributed and fault-tolerant.
It is part of a project in the class _Fault and Intrusion Tolerant Systems_ at the University of Luxembourg.

## Algorithm

Assume we have a main server A, and a backend server B, both of which are replicated. A and B have a tolerated fault number $f_A$ and $f_B$ respectively. We have the pattern:
$$
Client \rightarrow A \rightarrow B \rightarrow A \rightarrow Client
$$
Steps:
- Client send request to every replica in A.
- A does normal HotStuff (3 rounds).
- The leader of A sends a request to every replica in B. The leader in A will be periodically changed by view-changes in case the leader didn't send the message.
- B runs HotStuff, but skips the "leader-to-replica precommit" phase. They don't need this step, since the replicas in B would only ever get one request at a time, and the increasing sequence number would prevent replay attacks. (Like in PBFT, the sequence number would get refreshed by ViewChanges for replicas that didn't receive messages.)
- The leader of B sends the answer to every replica in A. As long as A keeps re-sending requests, B will do view-changes and resend the answer. As soon as A sends a fresh request, the B replicas know that the answer was received.
- A can repeat HotStuff without the precommit phase, same as B.
The leader of A sends one answer to the client.

## AI Disclosure

AI was used throughout the development for this program.