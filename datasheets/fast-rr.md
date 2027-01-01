# Fast RR: telling the peer what our link carries

WhatsApp's video packets carry a one-byte-header element 13 about once a second, in which the
receiver of the other direction's video describes the link. No reference implementation sends
it. The layout and the numbers are from packets of phones and from two live 1:1 calls on
2026-12-31; the names are from WhatsApp Web's engine.

## Wire form

`d8`, then nine bytes. A phone sent `d8 09 024761 0011dc4f 01`:

| bytes | field | value |
|---|---|---|
| `09` | bit set of what follows: 1 the rate, 8 the capacity with its state | the only one seen |
| `024761` | estimated bandwidth, bit/s, 24 bits | 149345 |
| `0011dc4f` | capacity of the link, bit/s, 32 bits | 1170511 |
| `01` | state, 0 while the others are 0 | 1 |

A phone starts with all zero, has values 1 to 4 s later, mostly 0.8 to 1.6 Mbit/s, and raises
them by some percent a second up to 9.6 Mbit/s. They fall under trouble.

## Proven live

One phone, one evening, two calls of a minute back to back, no loss in either:

| told | bitrate | picture |
|---|---|---|
| rate 0, capacity 1500000, state 1, from our first video packet on, once a second | 590 kbit/s after 4.5 s | 640x424 after 5.7 s |
| nothing | 110 kbit/s | 320x212 throughout |

## Assumed

From WhatsApp Web's engine and the settings the server sends, not shown for a phone:

- Only the last capacity counts, and only with state 1. If it is more than 900 kbit/s above the
  sender's rate, the sender goes half the way to it, for about 10 s after its start or until 1.3
  Mbit/s. A capacity below its rate ends that. So from 128 kbit/s there is no jump at less than
  1.03 Mbit/s, and one to 814 kbit/s at 1.5; that the phone stopped at 590 may come from a limit
  of 600 kbit/s in the first minute.
- The rate makes the sender take more loss when it is well above what arrives. We leave it 0, as
  tried.
- After the jump, slowing down is the sender's own work, from loss, receive rate and round trip in
  the RTCP reports. **How fast a phone does so on a link that is too slow is not measured.**

## What the code makes of it (`linkCapacity`)

- A pair is two packets in a row, by arrival and by sequence number, of one picture: the same
  timestamp, no marker on the first. In group calls pictures share timestamps. The capacity is
  the bits of the second packets over the time between the two arrivals, summed over all pairs.
- The first value needs 10 pairs. From then on the sums are halved once a second. After a second
  without video, as when the peer's camera was off, all starts anew.
- Never more than 1500000, the value tried live. It means "at least this".
- From 5 % loss in our latest report on the stream, if that is three packets or more, no more than
  that report's receive rate, and nothing if there is none yet. A phone starts with some 20
  packets a second: one or two lost must not end its jump.
- One fast RR a second at most, on one packet, none if no video came for a second. It travels in
  our video, so without our camera there is none, and later than about 10 s into the peer's video
  no jump is expected of it.
- Not in group calls, which also ends it when a 1:1 call becomes one: a group's bitrates seem to
  come from the relay, and one receiver's link says nothing about another's.

The ten pairs, the halving, the 5 % and the three packets are our choice. The measured version
has not run live. Over the logged arrival times of 39 video streams of phones and WhatsApp Web it
gives:

- the first value after 0.6 s in the median, 3.0 s for 90 % of them, 0.9 s in the two calls above,
  which would have been told 1500000 throughout;
- through simulated slower links, 20 runs each, a value that allows the jump within 10 s in this
  share of the runs:

| link | 300 kbit/s | 500 | 800 | 1000 |
|---|---|---|---|---|
| queues every packet, 5 ms of random delay | 0 % | 0 % | 7 % | 41 % |
| queues every packet, delivers every 10 ms | 0 % | 0 % | 5 % | 54 % |
| queues every packet, delivers every 40 ms | 0 % | 8 % | 54 % | 95 % |
| token bucket of 3 kB, 5 ms of random delay | 84 % | 99 % | 100 % | 100 % |
| token bucket of 8 kB, 5 ms of random delay | 100 % | 100 % | 100 % | 100 % |

### Where it does not protect

**A limit that lets bursts pass** (a token bucket: `tc tbf`, and probably many throttled tariffs
and routers) **is not seen at the start.** The first small pictures are below the limit and pass at
the speed of the line, so we tell 1500000, just as if it were fixed, and the phone may jump. No
measurement of gaps can see such a limit before its bucket is empty. A link that delivers in
batches, as mobile networks and Wi-Fi can, is overrated less often.

Seen live on 2027-01-01, with one phone, our camera on and WhatsApp's packets limited to 400 kbit/s
on their way to us:

| limit | told at first | picture |
|---|---|---|
| queues up to 50 packets (`tc netem`) | 348 kbit/s, no jump | 480x320 after 12 s, then stood still again and again |
| bucket of 64 kB (`tc tbf`) | 1500 | 640x424 after 7 s, then mostly still for the rest of the call |

In both the value then went up and down between 90 and 1500 kbit/s within seconds. So an overload
now holds it: for 30 s at most what got through, then 10 % more every 5 s, and never less than what
arrives or 100 kbit/s. It changes nothing about the first jump. **A bucket of 64 kB cannot be told from a fast link before
the jump**: the phone's first 110 to 200 kbit/s stay below 400, so the bucket stays full and every
packet passes at the speed of the line. The choice is between that overload on such links and
giving up the jump on all of them: a lower ceiling aims lower (1.1 Mbit/s at 614 kbit/s, by the
rule above) and still above 400; none below 1.03 Mbit/s leads to a jump at all.

What came late was most of the damage. The relay repeats what is not acknowledged, whatever our
side of the channel asks for: in the second call 606 of 1532 video packets came late, half of them by
more than 24 s and up to 72 s, and 29 never; in the first, 545 of 2098, half by 0.5 s and up to 4.7 s. What is
late by more than 100 ms is lost for the picture, but uses the link a second time.

Live later that day with the FORWARD TSN loop ended (`third_party/sctp`), before the floor of 100
kbit/s: on the plain slow link 90 s without a standstill, 114 to 175 kbit/s arriving. On the bucket
the picture was gone from about 5 to 20 s, then blocky, and steady from 60 s to the end at 200 s.
For some 40 s after the overload the relay sent old packets again, at up to 14 Mbit/s. From then on
we told 25 to 200 kbit/s, and 83 arrived: too little for a link of 400, hence the floor.

What remains is what follows the jump. Once a queue builds, the value falls: with the 590 kbit/s
stream through a bucket of 8 kB at 300 kbit/s we would tell 1500, 1500, 746, 333 and 300 kbit/s,
a second apart. If the limit drops packets instead, only the loss rule lowers it. The rest is the
phone's own control, whose speed is not measured. When the queue is gone the measurement rises
again; what we tell follows slowly (above).

So before this is used outside of tests, try it live on a limit of 300 and of 500 kbit/s, each
as a plain slow link and as a token bucket of 8 kB or more, and see how fast the phone slows down
and whether it jumps again. If it is slow, a lower ceiling is the next thing to try: 1.1 Mbit/s
would aim at 614 kbit/s by the rule above, untested.

A sender that spaces the packets of a picture is measured too low and does what it does untold.

## Validation

`TestFastRR` has the bytes above; `link_capacity_test.go` has the measurement on fast and slow
links and under loss, and the element in a call over the fake relay.
