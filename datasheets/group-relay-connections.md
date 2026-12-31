# Group calls: relay connections

What live group calls between this library, a phone and WhatsApp Web showed in December 2026,
and what the code makes of it. All of them had at most two others in the call. No capture of a
native client's connections exists for this.

## Who gets our media

Observed, in calls of us and two others:

- A member who connects to the relay after us gets none of our media over a connection older
  than theirs, whichever device they use. The other member still sees and hears us. Their
  client shows us as reconnecting.
- The relay accepts every allocate of ours that names them. Repeating it with a new
  transaction, leaving them out and naming them again, and asking 2 s after they joined did
  not help, nor did a `<transport>` stanza to their device.
- A second connection to the same relay, with the same allocate, does help: what we send over
  it reaches everybody. One made 1 s after the member's first packet was enough. A further one
  12 s after it, which earlier versions made as well, was never seen to change anything.
- What the others send keeps arriving on our first connection only. The second got nothing but
  the answers to its own allocates and pings.
- Once the first connection is closed nothing arrives any more at that relay.
- A member left and came back while two connections were open, and the new allocates went out on
  both. What the others sent arrived for less than a second more, then nothing, before any
  connection was replaced; what we sent still reached them. Seen once; since the uplink is
  closed with one other left, members left and came back without that.

Inferred, not proven:

- Between us and another client, media goes from the younger connection to the older one, not
  the other way round. Between native clients it goes both ways; what they do differently is
  not known.
- On one connection only the first allocate after a new relay transaction may decide who gets
  our media. That would explain why an allocate that first left the new member out, to wait for
  their key, was followed by failures only, and it is one reason not to do so.
- The second connection was the cause of the silence after that return.

So the code (`groupUplink`, `relayLink`):

- keeps the first connection for as long as the call is at that relay, for receiving;
- opens another for sending when a member joins and two or more others are connected, 1 s after
  the member's first packet, or 5 s after the roster without one. A member first heard after that
  gets another. The next such connection replaces the one before once it is up. Nothing tells us
  if one failed: with two or more others in the call, no member reports on our streams;
- sends a new allocate on the first connection only. The other repeats the one it was opened
  with until it is replaced; both get pings, and a binding request is answered where it came
  from;
- opens a new sending connection at once when somebody leaves and two or more are left, and
  closes it when one is left: the first connection reaches a single other, and whoever joins
  next finds us as the first time;
- sends over the first connection again if the other one dies, and opens a new one;
- ends the media if the first one dies, as nothing replaces it.

Not tried live: more than two others, a member first heard after 5 s, and the loss of either
connection.
