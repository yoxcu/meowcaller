# Group calls: relays, relay connections and camera streams

What live group calls between this library, a phone and WhatsApp Web showed in December 2026,
and what the code makes of it. All of them had at most two others in the call. No capture of a
native client's connections exists for this.

## Which relay the call is at

Observed:

- Each roster with a new relay transaction lists three relays. The members send one another
  their latency to each (`<relaylatency>` with the roster's transaction), 0.25 to 0.6 s after a
  join, after other changes up to 1.2 s and one relay at a time. `8388607` stands for a relay
  that is not reached; WhatsApp Web took one back after 2 s.
- 18 joins into a call with two others connected. At the relay with the lowest sum of their
  latencies we were in 14, and heard them in 13 at once; in the last nothing came for 2 s, and
  the relay listed first brought them. In the other 4 we were at another relay and heard nothing.
- When a member leaves or joins later, who stayed need not move. Of 5 leaves in one call, each
  followed by a move of ours to a relay with a lower sum or a try of the others, the member who
  stayed was not heard any more, nor back at the first relay, until the next roster, and at 4 of
  the 5 next ones only who had just joined was heard. With the media left where it was, who stayed was
  heard on through 3 leaves and 3 returns.

Inferred: the lowest sum is a good guess at a join, not the rule.

So the code (`relayElector`):

- elects at a join or an answer with two or more others connected, before it connects, after
  0.7 s at most; with one other, and in a call we place, it starts at the first relay listed and
  elects while nobody was heard;
- never leaves a relay that brings something, listed or not;
- elects when nothing arrived for 2 s after a roster change, and tries the other relays in the
  order of their sums if the elected one is silent too, each for 2 s. If all are, it ends at the
  elected one.

Not tried live: staying while another relay is the better one, all relays silent at a join, more
than two others.

## How a running call is joined

WhatsApp Web sends two allocates on its connection, 59 ms apart, the first without the receiver
subscriptions (`group-video-reactions.md`). `JoinRunning` does so whenever media starts with two
or more others connected. All joins heard since relays are elected began this way. Whether the
order matters is not known: before, joins failed and worked with each of three orders.

For up to 3 s after a join the relay may wrap packets in longer `0x09` envelopes than those in
the captures. The second byte counts the 16-bit words after the first four bytes.

## Who gets our media

Observed, in calls of us and two others:

- A member who connects to the relay after us gets none of our media over a connection older
  than theirs, whichever device they use. The other member still sees and hears us. Their
  client shows us as reconnecting.
- The relay accepts every allocate of ours that names them. Repeating it with a new
  transaction, leaving them out and naming them again, and asking 2 s after they joined did
  not help, nor did a `<transport>` stanza to their device.
- A second connection to the same relay, with the same allocate, does help: what we send over
  it reaches everybody. One made 1 s after the member's first packet was enough for as long as
  it was the last one: in 9 cases of 11 another followed after 11 s at the latest, as an
  experiment, and in the other 2 the member left or the call ended before. The later one was not
  seen to change anything.
- What the others send mostly keeps arriving on our first connection only. Where it was counted
  per connection, in 5 calls, the second got nothing but the answers to its own allocates and
  pings.
- In one call it went on over the second connection from the moment that was up (1.6 s after the
  second member came), at the full rate, and nothing came over the first. Nothing we did
  differs from the calls where it stayed. The code took the relay for silent then and left it
  2 s later. Nothing arrived over three connections to other relays and a new one to the
  same relay. Joining the call again helped. Both members went over at the same moment: no
  member was ever seen to be heard over one connection while another was over the other.
- Once the connection that the others' media arrives on is closed, nothing arrives any more at
  that relay.
- A member left and came back while two connections were open, and the new allocates went out on
  both. What the others sent arrived for less than a second more, then nothing, before any
  connection was replaced; what we sent still reached them. Seen once. With the second closed
  while one other was left, members left and came back without that.

Inferred, not proven:

- Between us and another client, media goes from the younger connection to the older one, not
  the other way round. Between native clients it goes both ways; what they do differently is
  not known.
- On one connection only the first allocate after a new relay transaction may decide who gets
  our media. That would explain why an allocate that first left the new member out, to wait for
  their key, was followed by failures only, and it is one reason not to do so.
- The second connection was the cause of the silence after that return.
- The relay goes over with everybody's media at once. So who is muted when it does, and was last
  heard over the first connection, will be heard over the second. Seen once, with both talking.

So the code (`groupUplink`, `relayLink`):

- keeps the connection that receives for as long as the call is at that relay. That is the
  first one, unless the members' packets come over the second: five authenticated ones in a row
  there, over 2 s, with none over the first in between, whoever sent them. Silence changes
  nothing, nor does it who leaves. The second then
  takes the first one's place, but not before a new allocate is due, another connection is
  opened, one other is left, or the first one dies: nothing is changed in a call that goes well;
- closes neither from the first packet over the other one until there are as many in a row over
  either (`relayReceiver`), and looks again each second. Until that is clear no further
  connection is opened, so who joins in that time does not get our media yet. That is some 2 s
  while anybody talks, but it would last if members were heard over different connections for
  good; the log then says once that it is not clear. A third connection is not opened for
  that, as what the relay does with three is not known. An idle connection did
  no harm for minutes in the probes; it was a changed roster with two open that did, so the new
  allocate goes out on one of them only;
- counts what arrives on either, authenticated or not, as the relay bringing something;
- opens another for sending when a member joins and two or more others are connected, 1 s after
  the member's first packet, or 5 s after the roster without one. A member first heard after that
  gets another. The next such connection replaces the one before once it is up. Nothing tells us
  if one failed: with two or more others in the call, no member reports on our streams;
- sends a new allocate on the connection that receives only. The other repeats the one it was opened
  with until it is replaced; both get pings, and a binding request is answered where it came
  from;
- opens a new sending connection at once when somebody leaves and two or more are left, and
  closes it when one is left who gets our media over the first connection, as the first to join
  does. It stays open for one who joined after another: closing it, live, left them without our
  media, and they went on sending `transport` stanzas until they ended the call 30 s later;
- never closes a new connection once an allocate went out on it, for want of a clear receiver:
  the relay may go on over it at once;
- sends over the first connection again if the other one dies, and opens a new one;
- ends the media if the one that receives dies, whichever it is, as nothing replaces it. If the
  first dies, the second replaces it if the last packet came there.

Not tried live: the second connection taking the first one's place, a member who stays for longer than 12 s with no further connection made, more
than two others, a member first heard after 5 s, and the loss of either connection.

## A camera can change its stream

Observed: about 5 s after our second connection was up, WhatsApp Web stopped its camera on
the stream of slot 2 and went on, with payload type 97, on an SSRC that is not derived from its
participant ID. Turning its camera off and on brought it back to the first stream. This
happened in two calls of two, and in none since.

Inferred: the new stream is one of the secondary-video streams a native allocate names, whose
SSRCs are random (`group-video-reactions.md`). That it is authenticated with the member's own
key, as all their streams are, is assumed; the packets themselves were not kept.

So a stream of unknown SSRC belongs to the member whose key authenticates it, and the member's
picture goes on from its first key frame. Only tests have run this so far.

## A camera can stop when the members change

Observed, in calls of us, a phone and WhatsApp Web, with Web's camera on:

- After the phone left, or we left and joined again, Web's audio went on and it said that its
  camera was on, but it sent no video, until its camera was turned off and on or its window got
  the focus. The stream then went on with the next sequence number.
- Web lost its own preview as well, in Firefox. With its window in focus the camera went on.

Inferred: it is the browser that does not open the camera again without focus, so presumably
nothing we send starts it.

A camera that is silent for another reason needs a key frame to be seen again, and our requests
went out only with a video packet of that member. So the code (`silentCamera`) asks also while
nothing comes, 5 times at most. Cameras did send again after such requests; that these were the
cause is not known.
