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
- The first value needs 10 pairs. From then on the sums are halved once a second.
- Never more than 1500000, the value tried live. It means "at least this".
- From 5 % loss in our latest report on the stream, no more than that report's receive rate, and
  nothing if there is none yet.
- One fast RR a second at most, on one packet, none if no video came for a second. It travels in
  our video, so without our camera there is none, and later than about 10 s into the peer's video
  no jump is expected of it.
- Not in group calls, which also ends it when a 1:1 call becomes one: a group's bitrates seem to
  come from the relay, and one receiver's link says nothing about another's.

The ten pairs, the halving and the 5 % are our choice. The measured version has not run live. Over
the logged arrival times of 39 video streams of phones and WhatsApp Web it gives:

- the first value after 0.6 s in the median, 3.0 s for 90 % of them, 0.9 s in the two calls above,
  which would have been told 1500000 throughout;
- through a simulated slower link with 5 ms of random delay, 20 runs each, a value that allows the
  jump in 0 % of the streams at 300 and 500 kbit/s, 7 % at 800 and 45 % at 1000;
- 0.45 to 0.51 Mbit/s for the 590 kbit/s stream through 500 kbit/s, and 0.27 to 0.32 through 300.

Links that drop packets rather than queue them were not simulated: there only the loss rule helps.
A sender that spaces the packets of a picture is measured too low and does what it does untold.

## Validation

`TestFastRR` has the bytes above; `link_capacity_test.go` has the measurement on fast and slow
links and under loss, and the element in a call over the fake relay.
